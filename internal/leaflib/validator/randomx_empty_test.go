// Copyright and license: see repository LICENSE (MIT).
package validator

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestRandomXEmptyResponse(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		blobAPI bool
		recover bool
	}{
		{"service unavailable", http.StatusServiceUnavailable, false, false},
		{"empty success body", http.StatusOK, true, false},
		{"retry recovers", http.StatusBadGateway, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const claimed = "b105"
			var calls atomic.Int32
			mux := http.NewServeMux()
			mux.HandleFunc("/seed", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			})
			mux.HandleFunc("/hash", func(w http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) > 1 && tc.recover {
					io.WriteString(w, claimed)
					return
				}
				w.WriteHeader(tc.status)
			})
			service := httptest.NewServer(mux)
			defer service.Close()
			v := NewRandomXValidator(service.URL)
			blob, seed := []byte("input"), []byte("seed")
			var valid bool
			var err error
			if tc.blobAPI {
				valid, err = v.ValidateBlobSeedResult(t.Context(), blob, seed, claimed)
			} else {
				valid, err = v.Validate(t.Context(), randomXShare(blob, seed, claimed, 1))
			}
			if tc.recover {
				if !valid || err != nil || calls.Load() != 2 {
					t.Fatalf("expected a valid share on retry, got valid=%v err=%v attempts=%d", valid, err, calls.Load())
				}
			} else if valid || err == nil || calls.Load() != rxHashMaxAttempts {
				t.Fatalf("expected a service error after retry budget, got valid=%v err=%v attempts=%d", valid, err, calls.Load())
			}
		})
	}
}
