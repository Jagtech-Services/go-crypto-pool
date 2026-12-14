// Copyright and license: see repository LICENSE (MIT).
package legacyapi

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/statsapi"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

func getLegacyJSON(t *testing.T, mux *http.ServeMux, path string, out any) {
	t.Helper()
	rr := doGet(t, mux, path)
	if rr.Code != http.StatusOK {
		t.Fatalf("%s: got %d %s", path, rr.Code, rr.Body.String())
	}
	if err := json.Unmarshal(rr.Body.Bytes(), out); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}

func TestMinerStatsSelectsOnePayoutCurrency(t *testing.T) {
	h, d := newTestHandler(Config{Network: poolpb.Network_NETWORK_TESTNET})
	d.stats.shareStats = statsapi.ShareStatsRecord{SharesSum: 101, ShareCount: 9}
	d.stats.balances = []statsapi.BalanceRecord{
		{Currency: "XMR", PendingBalance: 3, PaidBalance: 41},
		{Currency: "XTM", PendingBalance: 5, PaidBalance: 17},
	}
	d.payouts.rows = []PayoutRecord{{Currency: "XTM"}, {Currency: "XMR"}, {Currency: "XTM"}}
	for _, tc := range []struct {
		query, ticker string
		due, paid, tx int64
	}{
		{"", "XMR", 3, 41, 1},
		{"?currency=%20xTm%20", "XTM", 5, 17, 2},
	} {
		var row minerStatRowWithBalance
		getLegacyJSON(t, h.Mux(), "/miner/alice.rig/stats"+tc.query, &row)
		if row.Currency != tc.ticker || row.AmtDue != tc.due || row.AmtPaid != tc.paid || row.TxnCount != tc.tx {
			t.Fatalf("unexpected %s totals: %+v", tc.ticker, row)
		}
		if row.TotalHash != 101 || row.ValidShares != 9 {
			t.Fatalf("currency affected work totals: %+v", row)
		}
		p := d.payouts
		if p.gotCurrency != tc.ticker || p.gotAlgo != "RXM" || p.gotNetwork != "TESTNET" || p.gotAddr == nil || *p.gotAddr != "alice" {
			t.Fatalf("wrong payout scope: %+v", p)
		}
		for _, id := range []*string{p.gotPaymentID, d.stats.gotPaymentID, d.idents.gotPaymentID} {
			if id == nil || *id != "rig" {
				t.Fatal("payment ID dropped from a miner query")
			}
		}
	}
}

func TestLegacySingleCurrencyDefaults(t *testing.T) {
	for _, tc := range []struct{ algo, ticker string }{
		{"RXT", "XTM"}, {"C29", "XTM"}, {"SHA3X", "XTM"}, {"XMR", "XMR"}, {"ARQ", "ARQ"},
	} {
		t.Run(tc.algo, func(t *testing.T) {
			h, d := newTestHandler(Config{})
			d.stats.balances = []statsapi.BalanceRecord{{Currency: tc.ticker, PendingBalance: 7}}
			d.payouts.rows = []PayoutRecord{{Currency: tc.ticker, Amount: 19}}
			var row minerStatRowWithBalance
			getLegacyJSON(t, h.Mux(), "/miner/alice/stats?algo="+tc.algo, &row)
			if row.Currency != tc.ticker || row.AmtDue != 7 || row.TxnCount != 1 || d.payouts.gotPaymentID != nil {
				t.Fatalf("unexpected default scope: %+v", row)
			}
			var payments []paymentResponseRow
			getLegacyJSON(t, h.Mux(), "/pool/payments?algo="+tc.algo, &payments)
			if len(payments) != 1 || payments[0].Currency != tc.ticker || payments[0].Value != 19 {
				t.Fatalf("unexpected payment: %+v", payments)
			}
		})
	}
}

func TestPaymentCurrencyBeforePaginationAndLastPayment(t *testing.T) {
	h, d := newTestHandler(Config{})
	fee := int64(3)
	d.payouts.rows = []PayoutRecord{
		{ID: 4, Currency: "XTM", Amount: 95},
		{ID: 3, Currency: "XMR", Amount: 51},
		{ID: 2, Currency: "XTM", Amount: 42, Fee: &fee},
	}
	for _, path := range []string{"/pool/payments", "/pool/payments/pplns", "/miner/alice.id/payments"} {
		var rows []paymentResponseRow
		getLegacyJSON(t, h.Mux(), path+"?currency=xtm&limit=1&page=1", &rows)
		if len(rows) != 1 || rows[0].ID != 2 || rows[0].Currency != "XTM" || rows[0].Value != 42 || rows[0].Fee != fee {
			t.Fatalf("%s: unexpected second XTM page: %+v", path, rows)
		}
		if d.payouts.gotLimit != 1 || d.payouts.gotOffset != 1 {
			t.Fatalf("%s: pagination missing from repository call", path)
		}
	}
	for _, tc := range []struct {
		query, ticker string
		id            int64
	}{{"", "XMR", 3}, {"?currency=XTM", "XTM", 4}} {
		var row struct {
			Last paymentResponseRow `json:"last_payment"`
		}
		getLegacyJSON(t, h.Mux(), "/pool/stats"+tc.query, &row)
		if row.Last.Currency != tc.ticker || row.Last.ID != tc.id || d.payouts.gotAddr != nil || d.payouts.gotPaymentID != nil {
			t.Fatalf("wrong latest %s payment: %+v", tc.ticker, row.Last)
		}
	}
}

func TestNoFallbackFromEmptyPrimaryToSecondary(t *testing.T) {
	h, d := newTestHandler(Config{})
	d.stats.balances = []statsapi.BalanceRecord{{Currency: "XTM", PaidBalance: 10, PendingBalance: 20}}
	d.payouts.rows = []PayoutRecord{{Currency: "XTM", Amount: 10}}
	var row minerStatRowWithBalance
	getLegacyJSON(t, h.Mux(), "/miner/alice/stats", &row)
	if row.Currency != "XMR" || row.AmtPaid != 0 || row.AmtDue != 0 || row.TxnCount != 0 {
		t.Fatalf("unexpected primary balance: %+v", row)
	}
	var pool struct {
		Last json.RawMessage `json:"last_payment"`
	}
	getLegacyJSON(t, h.Mux(), "/pool/stats", &pool)
	if string(pool.Last) != "0" {
		t.Fatalf("last_payment = %s, want 0", pool.Last)
	}
}

func TestUnqualifiedAddressAggregatesOnlySameCurrency(t *testing.T) {
	h, d := newTestHandler(Config{})
	id := "id"
	d.stats.balances = []statsapi.BalanceRecord{
		{Currency: "XMR", PendingBalance: 7, PaidBalance: 5},
		{Currency: "XTM", PendingBalance: 80, PaidBalance: 70},
		{Currency: "XMR", PaymentID: &id, PendingBalance: 1, PaidBalance: 4},
	}
	var row minerStatRowWithBalance
	getLegacyJSON(t, h.Mux(), "/miner/alice/stats", &row)
	if row.AmtDue != 8 || row.AmtPaid != 9 || d.stats.gotPaymentID != nil || d.payouts.gotPaymentID != nil {
		t.Fatalf("unexpected combined balance: %+v", row)
	}

	// A trailing dot selects the empty payment ID, which differs from
	// omitting the payment ID and including all variants.
	var payments []paymentResponseRow
	getLegacyJSON(t, h.Mux(), "/miner/alice./payments", &payments)
	if id := d.payouts.gotPaymentID; id == nil || *id != "" {
		t.Fatal("empty payment ID lost on the way to the payouts query")
	}
}

func TestPaymentQueriesRejectInvalidCurrencyBeforeReading(t *testing.T) {
	for _, path := range []string{"/miner/alice/stats", "/pool/stats", "/pool/payments", "/pool/payments/solo", "/miner/alice/payments"} {
		for _, query := range []string{"currency=", "currency=%20", "currency=%ZZ", "currency=XMR&currency=XTM", "currency=unknown", "algo=RXT&currency=XMR", "algo=ARQ&currency=XTM"} {
			h, d := newTestHandler(Config{})
			rr := doGet(t, h.Mux(), path+"?"+query)
			if rr.Code != http.StatusBadRequest || d.payouts.gotAlgo != "" || d.network.gotAlgo != "" || d.stats.gotAlgo != "" {
				t.Errorf("%s?%s: expected 400 before reads, got %d %s", path, query, rr.Code, rr.Body.String())
			}
		}
	}
}

func TestBlockHistoryLabelsBothRewards(t *testing.T) {
	h, d := newTestHandler(Config{})
	chain, primary, secondary := "TARI", int64(22), int64(91)
	d.blocks.rows = []BlockRecord{{Value: &primary}, {Algo: "RXM", MergeMineChain: &chain, Value: &secondary}}
	var rows []blockResponseRow
	getLegacyJSON(t, h.Mux(), "/pool/blocks", &rows)
	if len(rows) != 2 || rows[0].Currency != "XMR" || rows[1].Currency != "XTM" ||
		rows[0].Value == nil || *rows[0].Value != primary || rows[1].Value == nil || *rows[1].Value != secondary {
		t.Fatalf("unexpected block history: %+v", rows)
	}
}
