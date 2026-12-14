// Copyright and license: see repository LICENSE (MIT).
package main

import (
	"fmt"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/currency"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/db"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/metrics"
)

// loadPayoutAmounts runs after the normal flag, environment and file merge.
// Each currency can independently override either default, including with zero.
func (cfg *config) loadPayoutAmounts() error {
	if cfg.disburseMinPayoutAtomic < 0 || cfg.forcePayoutFeeAtomic < 0 {
		return fmt.Errorf("backend: payout minimum and force fee must be nonnegative")
	}
	amounts := make(map[string]currency.PayoutAmounts, len(db.ValidCurrencies))
	for _, ticker := range db.ValidCurrencies {
		read := func(key string, fallback int64) (int64, error) {
			name := "GCPOOL_" + ticker + "_" + key
			value, err := envOrInt64Checked(name, fallback)
			if err != nil {
				return 0, err
			}
			if value < 0 {
				return 0, fmt.Errorf("%s must be nonnegative", name)
			}
			return value, nil
		}
		minimum, err := read("DISBURSE_MIN_PAYOUT_ATOMIC", cfg.disburseMinPayoutAtomic)
		if err != nil {
			return err
		}
		fee, err := read("FORCE_PAYOUT_FEE_ATOMIC", cfg.forcePayoutFeeAtomic)
		if err != nil {
			return err
		}
		amounts[ticker] = currency.PayoutAmounts{Minimum: minimum, ForceFee: fee}
	}
	cfg.payoutAmounts = amounts
	return nil
}

func (cfg config) amountsFor(ticker string) currency.PayoutAmounts {
	if amounts, ok := cfg.payoutAmounts[ticker]; ok {
		return amounts
	}
	return currency.PayoutAmounts{Minimum: cfg.disburseMinPayoutAtomic, ForceFee: cfg.forcePayoutFeeAtomic}
}

type balanceKey struct{ algo, network, ticker string }
type pendingSamples map[balanceKey]int64

// Seed the expected series, and retain any other groups actually observed
// in the ledger so even a historical combination resets when it drains.
func newPendingSamples() pendingSamples {
	values := make(pendingSamples)
	for _, algo := range db.ValidAlgos {
		for _, ticker := range db.ValidCurrencies {
			if currency.Validate(algo, ticker) != nil {
				continue
			}
			for _, network := range db.ValidNetworks {
				values[balanceKey{algo, network, ticker}] = 0
			}
		}
	}
	return values
}

// Refresh only after a successful poll. Set each gauge once per sample.
func (values pendingSamples) observe(m *metrics.Metrics, totals []db.PendingBalanceTotal) {
	for k := range values {
		values[k] = 0
	}
	for _, t := range totals {
		values[balanceKey{t.Algo, t.Network, t.Currency}] = t.Total
	}
	for k, n := range values {
		m.PendingBalanceOutstanding.WithLabelValues(k.algo, k.network, k.ticker).Set(float64(n))
	}
}
