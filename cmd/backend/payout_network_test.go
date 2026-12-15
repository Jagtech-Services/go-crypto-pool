// Copyright and license: see repository LICENSE (MIT).
package main

import (
	"math"
	"testing"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/payout"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/unlocker"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/wallet"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

func TestPayoutNetworkMismatchStopsBeforeCalculationOrCredit(t *testing.T) {
	// A stale row from another network must never be re-labelled with this
	// backend's network. Neither the calculator nor the DB should be reached.
	trigger := payoutTrigger{network: "MAINNET"}
	if err := trigger.TriggerPayout(t.Context(), unlocker.Block{ID: 1, Network: "TESTNET"}); err == nil {
		t.Fatal("trigger accepted a testnet block on mainnet")
	}
	repo := payoutRepositoryAdapter{network: "MAINNET"}
	if _, err := repo.ApplyBlockPayout(t.Context(), payout.BlockPayoutRun{BlockID: 1, Network: "TESTNET"}); err == nil {
		t.Fatal("adapter accepted testnet credits against mainnet shares")
	}
}

func TestAutomaticPayoutRequiresItsOwnFeeFamily(t *testing.T) {
	for _, tc := range []struct {
		name, disabled, enabled string
		cfg                     payout.Config
	}{
		{"Tari only", "RXM", "RXT", payout.Config{TariFeeAddress: "tari-fee", MoneroFeeAddress: "  "}},
		{"Monero only", "C29", "RXM", payout.Config{MoneroFeeAddress: "xmr-fee"}},
		{"additional coin only", "SHA3X", "XMR", payout.Config{ExtraFeeAddresses: map[string]string{"XMR": "additional-fee"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calc := payout.New(nil, tc.cfg)
			if calc.PrimaryEnabled(tc.disabled) || !calc.PrimaryEnabled(tc.enabled) {
				t.Fatalf("unexpected fee family for %+v", tc.cfg)
			}
			// With no applicable payout configuration a primary block can
			// mature without ever invoking the absent share repository.
			trigger := payoutTrigger{calc: calc, network: "TESTNET"}
			reward := int64(1_000)
			if err := trigger.TriggerPayout(t.Context(), unlocker.Block{ID: 1, Network: "TESTNET",
				Algo: tc.disabled, PoolType: "SOLO", Height: 10, Value: &reward}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRXMReceiptOptInAndNativeTransferTargets(t *testing.T) {
	var uc unlocker.Config
	cfg := config{payoutMoneroFeeAddress: "monero-fee", payoutTariFeeAddress: " "}
	w := new(wallet.TariWalletGRPC)
	wireAuxiliaryReceipt(&uc, cfg, w)
	if uc.AuxiliaryReceipt != nil {
		t.Fatal("Monero fee enabled XTM credits")
	}
	cfg.payoutTariFeeAddress = "tari-fee"
	wireAuxiliaryReceipt(&uc, cfg, nil)
	if uc.AuxiliaryReceipt != nil {
		t.Fatal("nil wallet enabled XTM credits")
	}
	wireAuxiliaryReceipt(&uc, cfg, w)
	if uc.AuxiliaryReceipt != w {
		t.Fatal("configured wallet missing from receipt reader")
	}
	want := map[string]bool{"RXT": true, "C29": true, "SHA3X": true}
	for _, target := range tariDisburseTargets("TESTNET") {
		if !want[target.Algo] || target.Network != "TESTNET" || target.Currency != "XTM" {
			t.Fatalf("unexpected automatic Tari transfer target: %+v", target)
		}
		delete(want, target.Algo)
	}
	if len(want) != 0 {
		t.Fatalf("missing transfer targets: %+v", want)
	}
}

func TestBuildPayoutCalculatorRejectsInvalidRates(t *testing.T) {
	for _, change := range []func(*config){
		func(c *config) { c.payoutPPSFeePercent = math.NaN() },
		func(c *config) { c.payoutPPLNSFeePercent = math.Inf(1) },
		func(c *config) { c.payoutSoloFeePercent = -1 },
		func(c *config) { c.payoutDonationPercent = 101 },
		func(c *config) { c.payoutPPLNSShareMulti = 0 },
	} {
		cfg := config{payoutTariFeeAddress: "fee", payoutTariDonationAddress: "donation", payoutPPLNSShareMulti: 2}
		change(&cfg)
		if calc, ok, err := buildPayoutCalculator(cfg, nil, poolpb.Network_NETWORK_TESTNET, nil); err == nil || ok || calc != nil {
			t.Fatalf("invalid payout settings accepted: enabled=%v err=%v", ok, err)
		}
	}
}

func TestDisabledPayoutsValidateReportedFees(t *testing.T) {
	// No addresses means no calculator, but /config and /pool/stats
	// still expose these percentages. The unused window can stay unset.
	for _, tc := range []struct {
		name    string
		cfg     config
		wantErr bool
	}{
		{"default", config{}, false},
		{"bounds", config{payoutPPLNSFeePercent: 100, payoutDonationPercent: 0}, false},
		{"PPS", config{payoutPPSFeePercent: math.NaN()}, true},
		{"PPLNS", config{payoutPPLNSFeePercent: math.Inf(1)}, true},
		{"solo", config{payoutSoloFeePercent: -1}, true},
		{"donation", config{payoutDonationPercent: 101}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calc, enabled, err := buildPayoutCalculator(tc.cfg, nil, poolpb.Network_NETWORK_TESTNET, nil)
			if calc != nil || enabled || (err != nil) != tc.wantErr {
				t.Fatalf("calculator present=%t enabled=%t err=%v, want disabled and error=%t", calc != nil, enabled, err, tc.wantErr)
			}
		})
	}
}
