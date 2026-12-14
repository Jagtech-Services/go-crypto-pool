// Copyright and license: see repository LICENSE (MIT).
package main

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/currency"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/db"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/metrics"
)

func TestCurrencyAmountsAfterConfigMerge(t *testing.T) {
	runPrecedenceCase(t, precedenceCase{
		toml: "disburse_min_payout_atomic = 21\nforce_payout_fee_atomic = 7\n",
		args: []string{"-disburse-min-payout-atomic=100"},
		env: map[string]string{
			"GCPOOL_FORCE_PAYOUT_FEE_ATOMIC":        "",
			"GCPOOL_XMR_DISBURSE_MIN_PAYOUT_ATOMIC": "0",
			"GCPOOL_XMR_FORCE_PAYOUT_FEE_ATOMIC":    "",
			"GCPOOL_XTM_DISBURSE_MIN_PAYOUT_ATOMIC": "",
			"GCPOOL_XTM_FORCE_PAYOUT_FEE_ATOMIC":    "0",
			"GCPOOL_ARQ_DISBURSE_MIN_PAYOUT_ATOMIC": "50",
			"GCPOOL_ARQ_FORCE_PAYOUT_FEE_ATOMIC":    "3",
			"GCPOOL_SAL_DISBURSE_MIN_PAYOUT_ATOMIC": "",
			"GCPOOL_SAL_FORCE_PAYOUT_FEE_ATOMIC":    "",
		},
		check: func(t *testing.T, cfg config) {
			if len(cfg.payoutAmounts) != len(db.ValidCurrencies) {
				t.Fatalf("incomplete currency settings: %v", cfg.payoutAmounts)
			}
			for ticker, want := range map[string]currency.PayoutAmounts{
				"XMR": {Minimum: 0, ForceFee: 7},
				"XTM": {Minimum: 100, ForceFee: 0},
				"ARQ": {Minimum: 50, ForceFee: 3},
				"SAL": {Minimum: 100, ForceFee: 7},
			} {
				if got := cfg.amountsFor(ticker); got != want {
					t.Errorf("%s = %+v, want %+v", ticker, got, want)
				}
			}
		},
	})
}

func TestRejectInvalidCurrencyAmounts(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"GCPOOL_XMR_FORCE_PAYOUT_FEE_ATOMIC", "-1"},
		{"GCPOOL_XTM_DISBURSE_MIN_PAYOUT_ATOMIC", "1.2"},
		{"GCPOOL_ARQ_FORCE_PAYOUT_FEE_ATOMIC", "9223372036854775808"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			var cfg config
			if err := cfg.loadPayoutAmounts(); err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("expected an error naming %s, got %v", tc.key, err)
			}
		})
	}
}

func TestPendingBalancesDrainIndependently(t *testing.T) {
	m := metrics.New("test")
	rows := []db.PendingBalanceTotal{
		{Algo: "RXM", Network: "TESTNET", Currency: "XMR", Total: 111},
		{Algo: "RXM", Network: "TESTNET", Currency: "XTM", Total: 222},
	}
	check := func(xmr, xtm string) {
		t.Helper()
		resp := httptest.NewRecorder()
		m.Handler().ServeHTTP(resp, httptest.NewRequest("GET", "/metrics", nil))
		for ticker, value := range map[string]string{"XMR": xmr, "XTM": xtm} {
			want := `pending_balance_outstanding{algo="RXM",currency="` + ticker + `",network="TESTNET"} ` + value + "\n"
			if !strings.Contains(resp.Body.String(), want) {
				t.Errorf("missing gauge %q", want)
			}
		}
	}
	samples := newPendingSamples()
	samples.observe(m, rows)
	check("111", "222")
	samples.observe(m, rows[1:])
	check("0", "222")
	samples.observe(m, nil)
	check("0", "0")
}
