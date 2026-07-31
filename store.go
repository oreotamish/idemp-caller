package idempcaller

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"sync"
	"time"
)

var ErrKeyMismatch = errors.New("idempotency: key reused for a different request")

func fingerprint(method, path string, body []byte) string {
	h := sha256.New()
	h.Write([]byte(method))
	h.Write([]byte{0})
	h.Write([]byte(path))
	h.Write([]byte{0})
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

type entry struct {
	fp        string
	done      chan struct{}
	status    int
	header    http.Header
	body      []byte
	failed    bool
	expiresAt time.Time
}

func (e *entry) isExpired(now time.Time) bool {
	select {
	case <-e.done:
		return !e.expiresAt.IsZero() && now.After(e.expiresAt)
	default:
		return false
	}
}

type Store struct {
	mu      sync.Mutex
	entries map[string]*entry
	ttl     time.Duration
	stop    chan struct{}
}

func NewStore(ttl time.Duration) *Store {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}

	s := &Store{
		entries: make(map[string]*entry),
		ttl:     ttl,
		stop:    make(chan struct{}),
	}

	go s.sweepLoop()
	return s

}

// Close stops the background sweep goroutine. Safe to call once.
func (s *Store) Close() { close(s.stop) }

// claim either registers a new in-flight entry for (key, fp) and
// returns it with isNew=true, or hands back the existing entry
// (in-flight or already completed) with isNew=false so the caller can
// wait on it. An expired entry is treated as absent and replaced.
func (s *Store) claim(key, fp string) (e *entry, isNew bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, ok := s.entries[key]; ok && !existing.isExpired(time.Now()) {
		if existing.fp != fp {
			return nil, false, ErrKeyMismatch
		}
		return existing, false, nil
	}

	e = &entry{fp: fp, done: make(chan struct{})}
	s.entries[key] = e
	return e, true, nil
}

// complete stores a cacheable response and releases any waiters.
func (s *Store) complete(e *entry, status int, header http.Header, body []byte) {
	e.status = status
	e.header = header
	e.body = body
	e.expiresAt = time.Now().Add(s.ttl)
	close(e.done)
}

// fail marks the entry as a non-cacheable failure, releases waiters
// (who will see failed=true and report a 409), then removes the key
// so the *next new* request may re-execute from scratch.
func (s *Store) fail(key string, e *entry) {
	e.failed = true
	close(e.done)

	s.mu.Lock()
	if s.entries[key] == e { // don't clobber a newer entry for this key
		delete(s.entries, key)
	}
	s.mu.Unlock()
}

// sweepLoop bounds memory from keys that are claimed once and never
// looked up again (claim() alone only reclaims a key lazily, on next
// access). Runs at ttl/2 so no completed entry outlives its TTL by
// more than half a period.
func (s *Store) sweepLoop() {
	t := time.NewTicker(s.ttl / 2)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case now := <-t.C:
			s.mu.Lock()
			for k, e := range s.entries {
				if e.isExpired(now) {
					delete(s.entries, k)
				}
			}
			s.mu.Unlock()
		}
	}
}
