// Copyright and license: see repository LICENSE (MIT).
package db_test

import (
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/db"
)

func TestPayoutReadsRequireNetwork(t *testing.T) {
	repo := db.NewRepository(nil)
	for _, network := range []string{"", "UNKNOWN"} {
		if _, err := repo.PendingBlocks(t.Context(), "RXM", network); err == nil {
			t.Errorf("PendingBlocks accepted network %q", network)
		}
		if _, err := repo.SharesAtHeight(t.Context(), "RXM", network, "PPS", 100); err == nil {
			t.Errorf("SharesAtHeight accepted network %q", network)
		}
		if _, err := repo.PreviousPPLNSHeight(t.Context(), "RXM", network, 100); err == nil {
			t.Errorf("PreviousPPLNSHeight accepted network %q", network)
		}
		if _, _, err := repo.SoloShare(t.Context(), "RXM", network, 100); err == nil {
			t.Errorf("SoloShare accepted network %q", network)
		}
	}
}

func TestIntegrationRXMPayoutReadsStayOnOneNetwork(t *testing.T) {
	_, repo, ctx := freshSchema(t)
	const height = 100
	networks := []string{"MAINNET", "TESTNET"}
	tari := "TARI"
	for i, network := range networks {
		for _, leg := range []*string{nil, &tari} {
			hash := network + "-primary"
			if leg != nil {
				hash = network + "-auxiliary"
			}
			if err := repo.InsertBlock(ctx, db.Block{
				Algo: "RXM", Network: network, PoolType: "PPS", Height: height,
				Hash: hash, MergeMineChain: leg, Valid: true, Difficulty: 1000,
			}); err != nil {
				t.Fatal(err)
			}
		}

		// The newer TESTNET finder would win an unscoped SOLO query.
		for _, mode := range []string{"PPS", "PPLNS", "SOLO"} {
			if err := repo.InsertShare(ctx, db.Share{
				Algo: "RXM", Network: network, PoolType: mode, BlockHeight: height,
				PaymentAddress: network + "-" + mode, FoundBlock: mode == "SOLO",
				Shares: 10, BlockDiff: 10, Timestamp: 1700000000 + int64(i),
			}, db.HeightPartitionBucketSize); err != nil {
				t.Fatal(err)
			}
		}
	}

	for _, network := range networks {
		t.Run(network, func(t *testing.T) {
			blocks, err := repo.PendingBlocks(ctx, "RXM", network)
			if err != nil || len(blocks) != 2 {
				t.Fatalf("pending blocks: %+v, err=%v", blocks, err)
			}
			primary, auxiliary := blocks[0], blocks[1]
			if primary.Network != network || primary.Hash != network+"-primary" || primary.MergeMineChain != nil ||
				auxiliary.Network != network || auxiliary.Hash != strings.ToLower(network)+"-auxiliary" ||
				auxiliary.MergeMineChain == nil || *auxiliary.MergeMineChain != tari {
				t.Fatalf("unexpected RXM legs: %+v", blocks)
			}
			for _, mode := range []string{"PPS", "PPLNS"} {
				rows, err := repo.SharesAtHeight(ctx, "RXM", network, mode, height)
				if err != nil || len(rows) != 1 || rows[0].PaymentAddress != network+"-"+mode {
					t.Fatalf("%s shares: %+v, err=%v", mode, rows, err)
				}
			}
			finder, found, err := repo.SoloShare(ctx, "RXM", network, height)
			if err != nil || !found || finder.PaymentAddress != network+"-SOLO" {
				t.Fatalf("SOLO finder: %+v, found=%t, err=%v", finder, found, err)
			}
		})
	}
}

func TestIntegrationNewPayoutMustMatchRecordedBlock(t *testing.T) {
	pool, repo, ctx := freshSchema(t)
	id := insertRXMBlock(t, pool, "recorded", nil)
	valid := testRun(id, []db.BlockCredit{{PayoutBucket: "pps", PaymentAddress: "miner", Amount: 10}})
	for _, tc := range []struct {
		name   string
		change func(*db.BlockPayoutRun)
	}{
		{"network", func(r *db.BlockPayoutRun) { r.Network = "MAINNET" }},
		{"algo", func(r *db.BlockPayoutRun) { r.Algo = "SHA3X" }},
		{"pool", func(r *db.BlockPayoutRun) { r.PoolType = "SOLO" }},
		{"height", func(r *db.BlockPayoutRun) { r.Height++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := valid
			tc.change(&run)
			if _, err := repo.ApplyBlockPayout(ctx, run); err == nil {
				t.Fatal("accepted a payout against a different block identity")
			}
			var count int
			if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM block_payouts) + (SELECT count(*) FROM balance)`).Scan(&count); err != nil || count != 0 {
				t.Fatalf("expected no claims or balances after refusal, got %d: %v", count, err)
			}
		})
	}
	out, err := repo.ApplyBlockPayout(ctx, valid)
	if err != nil || out.AlreadyApplied || out.TotalPaid != 10 || out.Currency != "XMR" {
		t.Fatalf("corrected payout: %+v, %v", out, err)
	}
}

func TestIntegrationSparsePPLNSHeights(t *testing.T) {
	_, repo, ctx := freshSchema(t)
	for _, row := range []struct {
		network, mode string
		height        int64
	}{
		{"TESTNET", "PPLNS", 0},
		{"TESTNET", "PPLNS", 7},
		{"MAINNET", "PPLNS", 3_099_998},
		{"TESTNET", "PPS", 3_099_999},
		{"TESTNET", "PPLNS", 3_100_000},
	} {
		if err := repo.InsertShare(ctx, db.Share{Network: row.network, Algo: "RXM", PoolType: row.mode, BlockHeight: row.height,
			PaymentAddress: "miner", Timestamp: 1700000000, Shares: 10, BlockDiff: 10}, db.HeightPartitionBucketSize); err != nil {
			t.Fatal(err)
		}
	}
	for before, want := range map[int64]int64{3_100_001: 3_100_000, 3_100_000: 7, 7: 0} {
		if got, err := repo.PreviousPPLNSHeight(ctx, "RXM", "TESTNET", before); err != nil || got != want {
			t.Fatalf("PPLNS below %d = %d, %v, want %d", before, got, err, want)
		}
	}
}

func TestIntegrationNoFirstPayoutAfterPrimaryStatusChange(t *testing.T) {
	pool, repo, ctx := freshSchema(t)
	for _, state := range []struct {
		name            string
		valid, unlocked bool
	}{
		{"invalidated", false, true},
		{"already resolved", true, true},
	} {
		id := insertRXMBlock(t, pool, state.name, nil)
		if err := repo.SetBlockStatus(ctx, id, state.valid, state.unlocked); err != nil {
			t.Fatal(err)
		}
		run := testRun(id, []db.BlockCredit{{PayoutBucket: "pps", PaymentAddress: "miner", Amount: 25}})
		if _, err := repo.ApplyBlockPayout(ctx, run); err == nil {
			t.Errorf("recorded a first payout after the block was %s", state.name)
		}
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM block_payouts) + (SELECT count(*) FROM balance)`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("stale primary claims or credits=%d, err=%v", count, err)
	}
}
