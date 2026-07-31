package idempcaller

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestIdempCallerCoalesces proves N concurrent Do calls on the same
// key run fn exactly once and all N receive its result.
func TestIdempCallerCoalesces(t *testing.T) {
	c := NewIdempCaller[int](16)

	var calls int32
	release := make(chan struct{})
	const n = 50

	var wg sync.WaitGroup
	results := make([]int, n)
	errs := make([]error, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			v, err, _ := c.Do("order-42", func() (int, error) {
				atomic.AddInt32(&calls, 1)
				<-release
				return 7, nil
			})
			results[i] = v
			errs[i] = err
		}(i)
	}

	time.Sleep(30 * time.Millisecond) // let all goroutines pile up behind the one executing
	close(release)
	wg.Wait()

	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("fn ran %d times, want 1", got)
	}
	for i := 0; i < n; i++ {
		if errs[i] != nil || results[i] != 7 {
			t.Fatalf("caller %d got (%d, %v), want (7, nil)", i, results[i], errs[i])
		}
	}
}

// TestIdempCallerStateless proves no entry survives past the call that
// created it — memory is bounded by concurrent keys, not history.
func TestIdempCallerStateless(t *testing.T) {
	c := NewIdempCaller[int](16)

	_, _, _ = c.Do("key-a", func() (int, error) { return 1, nil })
	_, _, _ = c.Do("key-b", func() (int, error) { return 2, nil })

	if n := c.inflight(); n != 0 {
		t.Fatalf("inflight = %d after calls completed, want 0", n)
	}
}

// TestIdempCallerDifferentKeysDontBlockEachOther proves two different
// keys execute concurrently rather than serializing through one lock.
func TestIdempCallerDifferentKeysDontBlockEachOther(t *testing.T) {
	c := NewIdempCaller[int](16)

	release := make(chan struct{})
	started := make(chan struct{}, 2)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		c.Do("key-a", func() (int, error) {
			started <- struct{}{}
			<-release
			return 1, nil
		})
	}()
	go func() {
		defer wg.Done()
		c.Do("key-b", func() (int, error) {
			started <- struct{}{}
			<-release
			return 2, nil
		})
	}()

	// Both must report "started" without either waiting on the other —
	// if they were serialized, the second wouldn't start until the
	// first (which is blocked on release) finished, and this would hang.
	deadline := time.After(2 * time.Second)
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-deadline:
			t.Fatal("keys serialized instead of running concurrently")
		}
	}

	close(release)
	wg.Wait()
}

// TestIdempCallerRepeatCallsReexecute proves calling Do again for a key
// after the previous call finished runs fn fresh — no caching.
func TestIdempCallerRepeatCallsReexecute(t *testing.T) {
	c := NewIdempCaller[int](16)

	var calls int32
	work := func() (int, error) {
		return int(atomic.AddInt32(&calls, 1)), nil
	}

	v1, _, _ := c.Do("key-c", work)
	v2, _, _ := c.Do("key-c", work)

	if v1 == v2 {
		t.Fatalf("second call reused first's result (%d == %d); want fresh execution", v1, v2)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("fn ran %d times across two sequential Do calls, want 2", got)
	}
}
