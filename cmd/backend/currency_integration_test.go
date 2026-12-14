// Copyright and license: see repository LICENSE (MIT).
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/authapi"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/db"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/legacyapi"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/statsapi"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

// Use a fresh schema for every connection so the fixtures and migrations
// cannot change the payout and balance tables used by other tests.
func currencyTestRepo(t *testing.T) *db.Repository {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(payoutTestDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	schema := pgx.Identifier{"currency_test_" + rand.Text()}.Sanitize()
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if _, err := pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("cleaning up currency test schema: %v", err)
		}
	})
	if err := db.ApplyMigrations(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	return db.NewRepository(pool)
}

func TestIntegrationCurrencyScopeHTTP(t *testing.T) {
	repo := currencyTestRepo(t)
	ctx := t.Context()
	const network = poolpb.Network_NETWORK_TESTNET
	mux := http.NewServeMux()
	stats := statsRepositoryAdapter{repo: repo}
	statsapi.NewHandler(stats, statsapi.Config{Network: network}).RegisterRoutes(mux)
	legacyapi.NewHandler(
		networkAPIRepositoryAdapter{repo: repo}, stats, addressMapRepositoryAdapter{repo: repo},
		legacyBlocksRepositoryAdapter{repo: repo}, legacyPayoutsRepositoryAdapter{repo: repo},
		legacyIdentifiersRepositoryAdapter{repo: repo}, legacyapi.Config{Network: network},
	).RegisterRoutes(mux)
	auth, err := authapi.NewHandler(authRepositoryAdapter{repo: repo}, authapi.Config{Network: network, JWTSecret: rand.Text()})
	if err != nil {
		t.Fatal(err)
	}
	auth.RegisterRoutes(mux)

	// Record completed batches in the repository, then accrue a fresh
	// pending balance. Interleave currencies and payment IDs so filtering
	// after pagination or counting all payouts would be visible.
	for _, s := range []struct {
		ticker, pid string
		paid, due   int64
	}{
		{"XTM", "one", 23, 0},
		{"XMR", "one", 11, 109},
		{"XTM", "one", 41, 436},
		{"XTM", "two", 82, 518},
	} {
		credit := func(amount int64) {
			t.Helper()
			if err := repo.CreditBalance(ctx, "RXM", "TESTNET", s.ticker, "alice", &s.pid, amount); err != nil {
				t.Fatal(err)
			}
		}
		credit(s.paid)
		rows, err := repo.PayableBalances(ctx, "RXM", "TESTNET", s.ticker, 1)
		if err != nil {
			t.Fatal(err)
		}
		var entries []db.DisburseEntry
		for _, row := range rows {
			if row.PaymentID != nil && *row.PaymentID == s.pid {
				entries = append(entries, db.DisburseEntry{BalanceID: row.ID, Amount: row.PendingBalance})
			}
		}
		if len(entries) != 1 || entries[0].Amount != s.paid {
			t.Fatalf("unexpected %s payment entries: %+v", s.ticker, entries)
		}
		id, err := repo.RecordPendingPayout(ctx, "RXM", "TESTNET", s.ticker, entries, s.paid)
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.CompletePayoutSent(ctx, id, entries, fmt.Sprintf("test-tx-%d", id), 1); err != nil {
			t.Fatal(err)
		}
		if s.due > 0 {
			credit(s.due)
		}
	}

	request := func(method, path, body string, status int, result any) {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, req)
		if rr.Code != status {
			t.Fatalf("%s %s: want %d, got %d %s", method, path, status, rr.Code, rr.Body.String())
		}
		if result != nil {
			if err := json.Unmarshal(rr.Body.Bytes(), result); err != nil {
				t.Fatalf("%s: %v", path, err)
			}
		}
	}
	type balance struct {
		Currency string `json:"currency"`
		PID      string `json:"payment_id"`
		Due      int64  `json:"pending_balance"`
		Paid     int64  `json:"paid_balance"`
	}
	var v1 struct{ Balances []balance }
	const balanceURL = "/api/v1/stats/balance?payment_address=alice&payment_id=one&algo=RXM"
	request(http.MethodGet, balanceURL, "", http.StatusOK, &v1)
	xmr, xtm := balance{"XMR", "one", 109, 11}, balance{"XTM", "one", 436, 64}
	if len(v1.Balances) != 2 || v1.Balances[0] != xmr || v1.Balances[1] != xtm {
		t.Fatalf("unexpected balances: %+v", v1.Balances)
	}
	request(http.MethodGet, balanceURL+"&currency=xtm", "", http.StatusOK, &v1)
	if len(v1.Balances) != 1 || v1.Balances[0] != xtm {
		t.Fatalf("unexpected XTM balances: %+v", v1.Balances)
	}

	for _, tc := range []struct {
		query string
		want  balance
		count int64
	}{{"", xmr, 1}, {"?currency=XTM", xtm, 2}} {
		var sums struct {
			Currency                  string
			AmtPaid, AmtDue, TxnCount int64
		}
		request(http.MethodGet, "/miner/alice.one/stats"+tc.query, "", http.StatusOK, &sums)
		if sums.Currency != tc.want.Currency || sums.AmtDue != tc.want.Due || sums.AmtPaid != tc.want.Paid || sums.TxnCount != tc.count {
			t.Fatalf("unexpected %s totals: %+v", tc.want.Currency, sums)
		}
	}
	var payments []struct {
		Currency string
		Value    int64
	}
	request(http.MethodGet, "/miner/alice.one/payments?currency=XTM&limit=1&page=1", "", http.StatusOK, &payments)
	if len(payments) != 1 || payments[0].Currency != "XTM" || payments[0].Value != 23 {
		t.Fatalf("unexpected payment history: %+v", payments)
	}

	checkFlags := func(scheduled bool) {
		t.Helper()
		for ticker, count := range map[string]int{"XMR": 1, "XTM": 2} {
			rows, err := repo.PayableBalances(ctx, "RXM", "TESTNET", ticker, 1)
			if err != nil || len(rows) != count {
				t.Fatalf("%s payable rows: %+v, %v", ticker, rows, err)
			}
			for _, row := range rows {
				want := scheduled && ticker == "XTM" && row.PaymentID != nil && *row.PaymentID == "one"
				if row.ForcePayout != want {
					t.Fatalf("wrong force flag for %s row %d: got %t, want %t", ticker, row.ID, row.ForcePayout, want)
				}
			}
		}
	}
	const forceURL = "/user/forcePayment"
	request(http.MethodPost, forceURL, `{"username":"alice.one","algo":"RXM"}`, http.StatusBadRequest, nil)
	checkFlags(false)
	request(http.MethodPost, forceURL, `{"username":"alice.one","algo":"RXM","currency":"xtm"}`, http.StatusOK, nil)
	checkFlags(true)
}
