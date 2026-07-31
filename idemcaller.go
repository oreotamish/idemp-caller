package idempcaller

import "sync"

// IdempCaller collapses concurrent calls that share the same key into
// one execution: if N goroutines call Do with the same key while a
// call for that key is already running, fn runs once and every
// caller gets its result.
//
// It is deliberately stateless: nothing survives past the call that
// created it. There's no TTL, no cache, no map entry left behind once
// fn returns — memory is bounded by concurrent in-flight keys, never
// by total request volume. Call it again a millisecond later for the
// same key and fn runs again. This is the piece that protects a
// thundering-herd instant; a TTL-cached idempotency layer (Store) is
// a different, complementary concern, not this one.
//
// The key space is sharded across N independent locks so throughput
// doesn't serialize through a single mutex at high concurrency — a
// call only contends with other keys that hash into the same shard.
type IdempCaller[T any] struct {
	shards []*shard[T]
	mask   uint32
}

type shard[T any] struct {
	mu    sync.Mutex
	calls map[string]*call[T]
}

type call[T any] struct {
	done chan struct{}
	val  T
	err  error
}

// NewIdempCaller creates a caller with shardCount shards, rounded up
// to the next power of two so the shard index is a mask, not a
// modulo. 256 is a reasonable default for one busy process; raise it
// if profiling shows shard-lock contention, lower it if the key space
// itself is small (more shards than plausible concurrent keys just
// wastes a bit of memory on empty maps).
func NewIdempCaller[T any](shardCount int) *IdempCaller[T] {
	n := nextPow2(shardCount)
	shards := make([]*shard[T], n)
	for i := range shards {
		shards[i] = &shard[T]{calls: make(map[string]*call[T])}
	}
	return &IdempCaller[T]{shards: shards, mask: uint32(n - 1)}
}

func nextPow2(n int) int {
	if n < 1 {
		n = 1
	}
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

// Do runs fn, or waits for and returns the result of an identical
// in-flight call for the same key. shared reports whether this caller
// rode an existing execution (true) or ran fn itself (false).
func (c *IdempCaller[T]) Do(key string, fn func() (T, error)) (val T, err error, shared bool) {
	s := c.shards[hashKey(key)&c.mask]

	s.mu.Lock()
	if existing, ok := s.calls[key]; ok {
		s.mu.Unlock()
		<-existing.done
		return existing.val, existing.err, true
	}

	cl := &call[T]{done: make(chan struct{})}
	s.calls[key] = cl
	s.mu.Unlock()

	cl.val, cl.err = fn()

	s.mu.Lock()
	delete(s.calls, key) // stateless: gone the instant fn returns
	s.mu.Unlock()

	close(cl.done)
	return cl.val, cl.err, false
}

// inflight reports how many keys are currently mid-flight, summed
// across shards. Test-only: lets tests assert the map truly empties
// out rather than trusting behavior they can't observe.
func (c *IdempCaller[T]) inflight() int {
	n := 0
	for _, s := range c.shards {
		s.mu.Lock()
		n += len(s.calls)
		s.mu.Unlock()
	}
	return n
}

// hashKey is FNV-1a, inlined rather than built through hash.Hash32,
// so hashing a key on the hot path doesn't allocate — this runs once
// per Do call, at whatever volume the caller drives.
func hashKey(key string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= prime32
	}
	return h
}
