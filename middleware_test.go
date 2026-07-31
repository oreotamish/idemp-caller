package idempcaller

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newReq(method, path, key, body string) *http.Request {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if key != "" {
		r.Header.Set(HeaderKey, key)
	}
	return r
}

// TestConcurrentInFlight proves that a retry arriving while the
// original is still executing does NOT re-run the handler: it blocks
// and receives the original's response.
func TestConcurrentInFlight(t *testing.T) {
	store := NewStore(time.Minute)
	defer store.Close()

	var calls int32
	release := make(chan struct{})
	started := make(chan struct{})

	handler := Middleware(store, Config{})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		close(started)
		<-release
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte("charged"))
	}))

	var wg sync.WaitGroup
	results := make([]*httptest.ResponseRecorder, 2)

	wg.Add(1)
	go func() {
		defer wg.Done()
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, newReq("POST", "/charge", "key-1", `{"amount":100}`))
		results[0] = rec
	}()

	<-started // first request is confirmed inside the handler, holding the claim

	wg.Add(1)
	go func() {
		defer wg.Done()
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, newReq("POST", "/charge", "key-1", `{"amount":100}`))
		results[1] = rec
	}()

	time.Sleep(20 * time.Millisecond) // let the second goroutine reach claim() and block on <-e.done
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("handler should not have run again yet, calls=%d", got)
	}

	close(release)
	wg.Wait()

	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("handler ran %d times, want 1", got)
	}
	for i, rec := range results {
		if rec.Code != http.StatusCreated || rec.Body.String() != "charged" {
			t.Fatalf("result %d = %d %q, want 201 \"charged\"", i, rec.Code, rec.Body.String())
		}
	}
}

// TestKeyMismatch proves a reused key with a different body is
// rejected, not executed, and does not disturb the original entry.
func TestKeyMismatch(t *testing.T) {
	store := NewStore(time.Minute)
	defer store.Close()

	var calls int32
	handler := Middleware(store, Config{})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusOK)
	}))

	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, newReq("POST", "/charge", "key-2", `{"amount":100}`))

	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, newReq("POST", "/charge", "key-2", `{"amount":999}`))

	if rec2.Code != http.StatusUnprocessableEntity {
		t.Fatalf("mismatched retry = %d, want 422", rec2.Code)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("handler ran %d times, want 1 (mismatch must not execute)", got)
	}
}

// TestServerErrorNotCached proves a 5xx is not cached: a retry with
// the same key and body re-executes rather than replaying the failure.
func TestServerErrorNotCached(t *testing.T) {
	store := NewStore(time.Minute)
	defer store.Close()

	var calls int32
	handler := Middleware(store, Config{})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))

	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, newReq("POST", "/charge", "key-3", `{"amount":100}`))
	if rec1.Code != http.StatusInternalServerError {
		t.Fatalf("first call = %d, want 500", rec1.Code)
	}

	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, newReq("POST", "/charge", "key-3", `{"amount":100}`))
	if rec2.Code != http.StatusOK {
		t.Fatalf("retry after 500 = %d, want 200 (should re-execute)", rec2.Code)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("handler ran %d times, want 2", got)
	}
}

// TestExpiry proves a completed entry stops being honored after its
// TTL, freeing the key for a fresh execution.
func TestExpiry(t *testing.T) {
	store := NewStore(30 * time.Millisecond)
	defer store.Close()

	var calls int32
	handler := Middleware(store, Config{})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusOK)
	}))

	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, newReq("POST", "/charge", "key-4", `{"amount":100}`))

	time.Sleep(60 * time.Millisecond) // outlive the TTL

	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, newReq("POST", "/charge", "key-4", `{"amount":100}`))

	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("handler ran %d times after expiry, want 2", got)
	}
}

// TestGetPassesThroughByDefault proves GET is never deduplicated even
// with a key present, under the default Config.
func TestGetPassesThroughByDefault(t *testing.T) {
	store := NewStore(time.Minute)
	defer store.Close()

	var calls int32
	handler := Middleware(store, Config{})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusOK)
	}))

	for i := 0; i < 3; i++ {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, newReq("GET", "/status", "same-key", ""))
	}

	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Fatalf("GET handler ran %d times, want 3 (GET is excluded by default)", got)
	}
}

// TestPatchIsProtectedByDefault proves the default config covers
// PATCH, not just POST.
func TestPatchIsProtectedByDefault(t *testing.T) {
	store := NewStore(time.Minute)
	defer store.Close()

	var calls int32
	handler := Middleware(store, Config{})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusOK)
	}))

	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, newReq("PATCH", "/user/1", "key-patch", `{"name":"a"}`))
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, newReq("PATCH", "/user/1", "key-patch", `{"name":"a"}`))

	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("PATCH handler ran %d times, want 1", got)
	}
	if rec2.Code != rec1.Code {
		t.Fatalf("retry got %d, want cached %d", rec2.Code, rec1.Code)
	}
}

// TestCustomMethodsConfig proves an explicit Methods list overrides
// the default entirely — including opting GET in, if the caller
// really wants that.
func TestCustomMethodsConfig(t *testing.T) {
	store := NewStore(time.Minute)
	defer store.Close()

	var calls int32
	handler := Middleware(store, Config{Methods: []string{"GET"}})(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&calls, 1)
			w.WriteHeader(http.StatusOK)
		}),
	)

	// GET is now protected because it's explicitly listed.
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, newReq("GET", "/report", "key-g", ""))
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, newReq("GET", "/report", "key-g", ""))
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("GET handler ran %d times, want 1 (explicitly protected)", got)
	}

	// POST is no longer protected because it's not in the custom list.
	rec3 := httptest.NewRecorder()
	handler.ServeHTTP(rec3, newReq("POST", "/report", "key-p", `{}`))
	rec4 := httptest.NewRecorder()
	handler.ServeHTTP(rec4, newReq("POST", "/report", "key-p", `{}`))
	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Fatalf("calls = %d, want 3 (1 GET + 2 unprotected POSTs)", got)
	}
}

// TestNoKeyPassthrough proves requests without the header are never
// deduplicated.
func TestNoKeyPassthrough(t *testing.T) {
	store := NewStore(time.Minute)
	defer store.Close()

	var calls int32
	handler := Middleware(store, Config{})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusOK)
	}))

	for i := 0; i < 3; i++ {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, newReq("POST", "/charge", "", `{"amount":100}`))
	}

	if got := atomic.LoadInt32(&calls); got != 3 {
		t.Fatalf("handler ran %d times, want 3 (no key = no dedup)", got)
	}
}
