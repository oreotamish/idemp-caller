// Command example runs a "charge a card" endpoint protected by the
// idempotency middleware, then drives it through a handful of client
// calls that demonstrate the guarantees end to end.
//
//	go run ./example
//
// After the demo output, the server keeps running on :8080 so you can
// also poke it by hand:
//
//	curl -X POST localhost:8080/charge -H 'Idempotency-Key: abc123' -d '{"amount":500}'
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"idempcaller"
)

const baseURL = "http://localhost:8080"

func main() {
	store := idempcaller.NewStore(10 * time.Minute)
	defer store.Close()

	var chargeCount int32
	charge := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&chargeCount, 1)
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, "charge #%d executed\n", n)
	})

	updateNote := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&chargeCount, 1)
		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, "note updated #%d\n", n)
	})

	mux := http.NewServeMux()
	mux.Handle("/charge", idempcaller.Middleware(store, idempcaller.Config{})(charge))
	mux.Handle("/note", idempcaller.Middleware(store, idempcaller.Config{})(updateNote))

	srv := &http.Server{Addr: ":8080", Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	waitForServer()

	runDemo()

	log.Println("demo done — server still listening on :8080, Ctrl+C to stop")
	select {} // keep serving for manual curl use
}

func waitForServer() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for {
		resp, err := SendRequest(ctx, RequestParams{Method: "GET", URL: baseURL + "/charge"})
		_ = resp
		if err == nil {
			return
		}
		select {
		case <-ctx.Done():
			log.Fatal("server never came up")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func runDemo() {
	ctx := context.Background()
	key := map[string]string{"Idempotency-Key": "demo-key-1"}
	body := []byte(`{"amount":700}`)

	fmt.Println("--- same key, same body, twice: should not re-execute ---")
	for i := 0; i < 2; i++ {
		resp, err := SendRequest(ctx, RequestParams{
			Method: "POST", URL: baseURL + "/charge", Headers: key, Body: body,
		})
		printResult(resp, err)
	}

	fmt.Println("--- same key, different body: should be rejected, not executed ---")
	resp, err := SendRequest(ctx, RequestParams{
		Method: "POST", URL: baseURL + "/charge", Headers: key, Body: []byte(`{"amount":999}`),
	})
	printResult(resp, err)

	fmt.Println("--- PATCH is protected by default too ---")
	patchKey := map[string]string{"Idempotency-Key": "demo-key-2"}
	for i := 0; i < 2; i++ {
		resp, err := SendRequest(ctx, RequestParams{
			Method: "PATCH", URL: baseURL + "/note", Headers: patchKey, Body: []byte(`{"text":"hi"}`),
		})
		printResult(resp, err)
	}

	fmt.Println("--- GET is excluded by default: same key, still re-executes ---")
	for i := 0; i < 2; i++ {
		resp, err := SendRequest(ctx, RequestParams{
			Method: "GET", URL: baseURL + "/charge", Headers: key,
		})
		printResult(resp, err)
	}
}

func printResult(resp Response, err error) {
	if err != nil {
		fmt.Println("  error:", err)
		return
	}
	fmt.Printf("  %d %s", resp.StatusCode, resp.Data)
}
