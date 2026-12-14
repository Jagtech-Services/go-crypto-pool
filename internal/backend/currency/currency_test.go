// Copyright and license: see repository LICENSE (MIT).
package currency_test

import (
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/currency"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/db"
)

func TestSettlementUnits(t *testing.T) {
	chain := "TARI"
	if got := currency.ForBlock("RXM", &chain); got != "XTM" {
		t.Fatalf("RXM auxiliary block pays %q", got)
	}
	for _, algo := range db.ValidAlgos {
		primary := algo
		switch algo {
		case "RXM":
			primary = "XMR"
		case "RXT", "C29", "SHA3X":
			primary = "XTM"
		}
		got, err := currency.ForRead(algo, "")
		if err != nil || got != primary {
			t.Errorf("%s read default = %q, %v, want %q", algo, got, err, primary)
		}
		got, err = currency.ForRequest(algo, "")
		if algo == "RXM" {
			if err == nil {
				t.Error("implicit RXM request accepted")
			}
		} else if err != nil || got != primary {
			t.Errorf("%s request default = %q, %v, want %q", algo, got, err, primary)
		}
		for _, ticker := range db.ValidCurrencies {
			valid := ticker == primary || (algo == "RXM" && ticker == "XTM")
			got, err := currency.ForRequest(algo, strings.ToLower(ticker))
			if (err == nil) != valid || (valid && got != ticker) {
				t.Errorf("%s/%s request = %q, %v, want valid=%t", algo, ticker, got, err, valid)
			}
			if err := currency.Validate("", ticker); err != nil {
				t.Error(err)
			}
		}
	}
}

func TestRejectUnknownUnits(t *testing.T) {
	for _, pair := range [][2]string{{"", ""}, {"", "RXM"}, {"RXM", "xmr"}, {"BAD", "XMR"}, {"XTM", "XTM"}} {
		if err := currency.Validate(pair[0], pair[1]); err == nil {
			t.Errorf("accepted invalid canonical pair %q", pair)
		}
	}
	if _, err := currency.ForRequest("", "XMR"); err == nil {
		t.Error("accepted a request with no algorithm")
	}
}
