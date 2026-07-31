package idempcaller

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
)

const HeaderKey = "Idempotency-Key"

type Config struct {
	// Default: POST, PUT, PATCH, DELETE. GET/HEAD/OPTIONS are
	// deliberately excluded by default: HTTP already defines them as
	// safe (no side effects), so retry-safety for them is HTTP
	// caching's job, not this middleware's — running the claim/store
	// machinery on them would be pure overhead for no correctness
	// gain. If your API genuinely mutates state on GET (it happens),
	// list it explicitly and it will be protected too.
	Methods []string
}

func defaultMethods() map[string]bool {
	return map[string]bool{
		http.MethodPost:   true,
		http.MethodPut:    true,
		http.MethodPatch:  true,
		http.MethodDelete: true,
	}
}

// Middleware wraps next so that requests carrying the same
// Idempotency-Key, on a protected method (see Config), execute the
// handler at most once.
func Middleware(store *Store, cfg Config) func(http.Handler) http.Handler {
	methods := defaultMethods()
	if len(cfg.Methods) > 0 {
		methods = make(map[string]bool, len(cfg.Methods))
		for _, m := range cfg.Methods {
			methods[strings.ToUpper(m)] = true
		}
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !methods[r.Method] {
				next.ServeHTTP(w, r)
				return
			}

			key := r.Header.Get(HeaderKey)
			if key == "" {
				next.ServeHTTP(w, r)
				return
			}

			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, "failed to read body", http.StatusBadRequest)
				return
			}
			r.Body.Close()

			fp := fingerprint(r.Method, r.URL.Path, body)
			e, isNew, err := store.claim(key, fp)
			if err != nil {
				http.Error(w, err.Error(), http.StatusUnprocessableEntity)
				return
			}

			if !isNew {
				<-e.done
				if e.failed {
					http.Error(w, "original request for this key failed; retry to re-execute", http.StatusConflict)
					return
				}
				writeFrom(w, e.status, e.header, e.body)
				return
			}

			r.Body = io.NopCloser(bytes.NewReader(body))
			rec := httptest.NewRecorder()
			next.ServeHTTP(rec, r)

			if rec.Code >= 500 {
				store.fail(key, e)
				writeFrom(w, rec.Code, rec.Header(), rec.Body.Bytes())
				return
			}

			store.complete(e, rec.Code, rec.Header().Clone(), rec.Body.Bytes())
			writeFrom(w, rec.Code, rec.Header(), rec.Body.Bytes())
		})
	}
}

func writeFrom(w http.ResponseWriter, status int, header http.Header, body []byte) {
	dst := w.Header()
	for k, v := range header {
		dst[k] = v
	}
	w.WriteHeader(status)
	w.Write(body)
}
