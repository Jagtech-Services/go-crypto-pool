// Copyright and license: see repository LICENSE (MIT).
package api

import (
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/transport"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

func TestShareAccountingBounds(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		height, shares, diff int64
		field                string
	}{
		{"next height", 1<<32 + 1, 1, 1, "block_height"},
		{"partition overflow", math.MaxInt64, 1, 1, "block_height"},
		{"no work", 1, 0, 1, "shares"},
		{"negative work", 1, -1, 1, "shares"},
		{"missing difficulty", 1, 1, 0, "block_diff"},
		{"negative difficulty", 1, 1, -1, "block_diff"},
		{"excess credit", 1, 101, 100, "shares"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeRepo{}
			s := validShare()
			s.BlockHeight, s.Shares, s.BlockDiff = tc.height, tc.shares, tc.diff
			rr := postProto(t, NewHandler(repo, Config{}).Mux(), "/api/v1/share", s, nil)
			if rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), tc.field) {
				t.Fatalf("want 400 identifying %s, got %d %s", tc.field, rr.Code, rr.Body.String())
			}
			if len(repo.shares) != 0 {
				t.Fatal("invalid share reached storage")
			}
		})
	}
}

func TestBlockAccountingBounds(t *testing.T) {
	for _, tc := range []struct {
		name         string
		height, diff int64
	}{
		{"next height", 1<<32 + 1, 1},
		{"height overflow", math.MaxInt64, 1},
		{"negative difficulty", 1, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeRepo{}
			b := validBlock()
			b.Height, b.Difficulty = tc.height, tc.diff
			rr := postProto(t, NewHandler(repo, Config{}).Mux(), "/api/v1/block", b, nil)
			if rr.Code != http.StatusBadRequest || len(repo.blocks) != 0 {
				t.Fatalf("want 400 before storage, got %d and %d inserts", rr.Code, len(repo.blocks))
			}
		})
	}
}

func TestBlockStartsPendingForEveryReportedStatus(t *testing.T) {
	repo := &fakeRepo{}
	mux := NewHandler(repo, Config{}).Mux()
	for i := range 4 {
		b := validBlock()
		b.Unlocked, b.Valid = i&1 != 0, i&2 != 0
		b.Hash = strings.Repeat(string(rune('a'+i)), 64)
		b.Height, b.Difficulty = 1<<32, 0
		rr := postProto(t, mux, "/api/v1/block", b, nil)
		if rr.Code != http.StatusCreated || len(repo.blocks) != i+1 {
			t.Fatalf("got %d %s and %d inserts", rr.Code, rr.Body.String(), len(repo.blocks))
		}
		got := repo.blocks[i]
		if got.Unlocked || !got.Valid || got.Hash != b.Hash || got.Height != b.Height || got.Difficulty != 0 {
			t.Fatalf("reported unlocked=%t valid=%t, stored %+v", b.Unlocked, b.Valid, got)
		}
	}
}

// A protobuf height omitted on the wire decodes as zero. Reject incomplete
// reports before either one can reserve the unique Tari hash.
func TestTariAttributionRequiresWorkHeight(t *testing.T) {
	repo := &fakeRepo{}
	mux := NewHandler(repo, Config{}).Mux()
	chain, hash := "TARI", strings.Repeat("ab", 32)
	s := validShare()
	s.Algo, s.FoundBlock, s.TariBlockHash, s.BlockHeight = poolpb.Algo_ALGO_RXM, true, hash, 0
	b := validBlock()
	b.Algo, b.MergeMineChain, b.Hash, b.Height = s.Algo, &chain, hash, 0
	b.Network, b.PoolType = s.Network, s.PoolType
	if rr := postProto(t, mux, "/api/v1/share", s, nil); rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), "block_height") {
		t.Fatalf("finder without height: %d %s", rr.Code, rr.Body.String())
	}
	if rr := postProto(t, mux, "/api/v1/block", b, nil); rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), "height") {
		t.Fatalf("block without height: %d %s", rr.Code, rr.Body.String())
	}
	s.BlockHeight, s.PaymentAddress = 1, "\t "
	if rr := postProto(t, mux, "/api/v1/share", s, nil); rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), "payment_address") {
		t.Fatalf("blank finder: %d %s", rr.Code, rr.Body.String())
	}
	if len(repo.shares) != 0 || len(repo.blocks) != 0 {
		t.Fatal("incomplete Tari attribution reached storage")
	}
}

// The leaf transport submits one item per request. A rejected item must not
// prevent the same client from reporting later shares or both legs of a find.
func TestLeafTransportMixedSubmissions(t *testing.T) {
	repo := &fakeRepo{}
	server := httptest.NewServer(NewHandler(repo, Config{Network: poolpb.Network_NETWORK_TESTNET}).Mux())
	defer server.Close()
	client, err := transport.NewHTTPProtobufTransport(transport.HTTPProtobufTransportConfig{BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	for _, algo := range []poolpb.Algo{poolpb.Algo_ALGO_RXT, poolpb.Algo_ALGO_C29, poolpb.Algo_ALGO_SHA3X, poolpb.Algo_ALGO_RXM, poolpb.Algo_ALGO_XMR} {
		s := validShare()
		s.Algo, s.BlockHeight = algo, 1<<32
		s.Shares, s.BlockDiff = math.MaxInt64, math.MaxInt64
		if err := client.SubmitShare(t.Context(), s); err != nil {
			t.Fatalf("submit %s share: %v", algo, err)
		}
	}
	s := validShare()
	s.Shares = s.BlockDiff + 1
	if err := client.SubmitShare(t.Context(), s); err == nil {
		t.Fatal("excess credit accepted")
	}
	// A custom share weight may be below block_diff. The network target
	// is independent of the submitted share's weight.
	s.BlockHeight, s.Shares, s.BlockDiff, s.NetworkDiff = 0, 17, 23, 11
	if err := client.SubmitShare(t.Context(), s); err != nil {
		t.Fatal(err)
	}

	b := validBlock()
	b.Algo, b.Network, b.Valid = poolpb.Algo_ALGO_RXM, s.Network, true
	b.Height, b.Difficulty = 0, math.MaxInt64
	if err := client.SubmitBlock(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	chain := "TARI"
	b.Hash, b.MergeMineChain, b.Height = strings.Repeat("ab", 32), &chain, 1
	if err := client.SubmitBlock(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	server.Close()
	if len(repo.shares) != 6 || repo.shares[5].Shares != 17 || repo.shares[5].BlockDiff != 23 {
		t.Fatalf("unexpected shares: %+v", repo.shares)
	}
	if len(repo.blocks) != 2 || repo.blocks[0].MergeMineChain != nil || repo.blocks[1].MergeMineChain == nil || *repo.blocks[1].MergeMineChain != chain {
		t.Fatalf("unexpected blocks: %+v", repo.blocks)
	}
}
