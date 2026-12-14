// Copyright and license: see repository LICENSE (MIT).
package main

import (
	"testing"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/payout"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/unlocker"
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
