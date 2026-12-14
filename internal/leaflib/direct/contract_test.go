// Copyright and license: see repository LICENSE (MIT).
package direct

import (
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/solo"
)

func TestPublicWireContract(t *testing.T) {
	h := newDirectTestHarness(t, 1000, 1<<62)
	// Recorded against the original public server over the miner connection.
	want := []string{
		`{"id":1,"jsonrpc":"2.0","result":"KEEPALIVED"}`,
		`{"id":2,"jsonrpc":"2.0","error":"unknown method: unknown","result":""}`,
		`{"id":3,"jsonrpc":"2.0","error":"invalid address provided, please use a valid address","result":""}`,
		`{"id":4,"jsonrpc":"2.0","error":"login required before submit","result":""}`,
		`{"id":5,"jsonrpc":"2.0","error":"login required before getjob","result":""}`,
		`{"id":6,"jsonrpc":"2.0","result":"KEEPALIVED"}`,
	}
	for i, method := range []string{"keepalived", "unknown", "login", "submit", "getjob", "keepalived"} {
		h.send(solo.Request{ID: i + 1, JsonRPC: "2.0", Method: method})
		if got := strings.TrimSpace(string(h.recvRaw())); got != want[i] {
			t.Fatalf("%s: got %s, want %s", method, got, want[i])
		}
	}
}
