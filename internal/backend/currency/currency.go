// Copyright and license: see repository LICENSE (MIT).

// Package currency identifies the settlement unit of a pool balance.
// The mining algorithm alone does not identify the unit for RXM.
package currency

import (
	"errors"
	"fmt"
	"strings"

	"github.com/Jagtech-Services/go-crypto-pool/internal/coinprofile"
)

// ForBlock mirrors the ledger's mapping of a recorded block to its reward unit.
// The share stream stays RXM for both legs of a merge-mined block.
func ForBlock(algo string, mergeMineChain *string) string {
	switch algo {
	case "RXM":
		if mergeMineChain == nil {
			return "XMR"
		}
		return "XTM"
	case "RXT", "C29", "SHA3X":
		return "XTM"
	}
	if p, ok := coinprofile.Lookup(algo); ok && p.Ticker == algo {
		return p.Ticker
	}
	return ""
}

// Validate checks canonical ticker strings. Only a cross-algorithm read
// can omit algo. Callers that write must validate the algorithm too.
func Validate(algo, ticker string) error {
	if ticker == "" {
		return errors.New("currency is required")
	}
	if algo == "" {
		if ticker == "XTM" {
			return nil
		}
		if p, ok := coinprofile.Lookup(ticker); ok && p.Ticker == ticker {
			return nil
		}
		return fmt.Errorf("unknown currency %q", ticker)
	}
	if ticker == ForBlock(algo, nil) || (algo == "RXM" && ticker == "XTM") {
		return nil
	}
	return fmt.Errorf("invalid currency %q for algorithm %q", ticker, algo)
}

// ForRead keeps existing scalar clients on the primary unit by default.
func ForRead(algo, ticker string) (string, error) {
	if algo == "" {
		return "", errors.New("algorithm is required")
	}
	if ticker == "" {
		ticker = ForBlock(algo, nil)
	}
	ticker = strings.ToUpper(ticker)
	if err := Validate(algo, ticker); err != nil {
		return "", err
	}
	return ticker, nil
}

// ForRequest requires a deliberate unit selection whenever an algorithm
// can earn two currencies, even if only one balance exists today.
func ForRequest(algo, ticker string) (string, error) {
	if algo == "RXM" && ticker == "" {
		return "", errors.New("currency is required for RXM (XMR or XTM)")
	}
	return ForRead(algo, ticker)
}

// PayoutAmounts are expressed in atomic units of a single currency.
type PayoutAmounts struct {
	Minimum  int64 `json:"min_wallet_payout"`
	ForceFee int64 `json:"force_payout_fee_atomic"`
}
