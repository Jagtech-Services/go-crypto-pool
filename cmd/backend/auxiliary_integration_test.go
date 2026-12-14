// Copyright and license: see repository LICENSE (MIT).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/api"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/db"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/unlocker"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/transport"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

// Fail only the separate block status write after the real ledger commit.
type failAuxiliaryStatus struct {
	unlockerRepositoryAdapter
	blockID int64
}

func (s failAuxiliaryStatus) SetBlockStatus(ctx context.Context, id int64, valid, unlocked bool) error {
	if id == s.blockID {
		return errors.New("interrupted after the ledger commit")
	}
	return s.unlockerRepositoryAdapter.SetBlockStatus(ctx, id, valid, unlocked)
}

func TestIntegrationRXMSeparateChainHeightAndShareHeight(t *testing.T) {
	const (
		shareHeight   = 3_100_000
		tariHeight    = 4_096
		network       = poolpb.Network_NETWORK_TESTNET
		primaryTarget = 2000
		tariTarget    = 1000
		reward        = 100000
	)
	for _, tc := range []struct {
		mode                         poolpb.PoolType
		shares, miner, fee, donation int64
	}{
		{poolpb.PoolType_POOL_TYPE_PPS, 1000, 98000, 1700, 300},
		{poolpb.PoolType_POOL_TYPE_PPLNS, 2000, 99000, 850, 150},
		{poolpb.PoolType_POOL_TYPE_SOLO, 1, 99500, 425, 75},
	} {
		t.Run(tc.mode.String(), func(t *testing.T) {
			repo := currencyTestRepo(t)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			nodeAddr, walletAddr, hash := auxiliaryTestRPCs(t, tariHeight, reward, tariTarget)
			cfg := config{tariGRPCAddr: nodeAddr, tariWalletGRPCAddr: walletAddr, unlockerTariMaturity: 60,
				payoutTariFeeAddress: "tari-fee", payoutTariDonationAddress: "tari-donation",
				payoutMoneroFeeAddress: "monero-fee", payoutMoneroDonationAddress: "monero-donation",
				payoutPPSFeePercent: 2, payoutPPLNSFeePercent: 1, payoutSoloFeePercent: 0.5,
				payoutPPLNSShareMulti: 2, payoutDonationPercent: 15,
			}
			conn, err := dialTariNode(nodeAddr)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			uc, ok, err := buildUnlockerConfig(cfg, tari_generated.NewBaseNodeClient(conn), nil)
			if err != nil || !ok {
				t.Fatalf("verifiers: %v, %v", ok, err)
			}
			calc, ok, err := buildPayoutCalculator(cfg, repo, network, nil)
			if err != nil || !ok {
				t.Fatalf("calculator: %v, %v", ok, err)
			}
			uc.PayoutTrigger = payoutTrigger{calc: calc, network: "TESTNET"}
			// Construct the normal client against a read-only loopback wallet.
			// Never start a disbursement loop in an accounting test.
			_, w, _, ok, err := buildTariDisburseEngine(cfg, repo, nil, nil)
			if err != nil || !ok {
				t.Fatalf("wallet: %v, %v", ok, err)
			}
			defer w.Close()
			adapter := unlockerRepositoryAdapter{repo: repo, network: "TESTNET"}
			server := httptest.NewServer(api.NewHandler(repositoryAdapter{repo: repo}, api.Config{Network: network}).Mux())
			defer server.Close()
			leaf, err := transport.NewHTTPProtobufTransport(transport.HTTPProtobufTransportConfig{BaseURL: server.URL})
			if err != nil {
				t.Fatal(err)
			}

			// A real leaf submits two blocks with the same RXM height and
			// target. Neither the share timestamp nor the block value is proof.
			primaryHash := strings.Repeat("ab", 32)
			leg := "TARI"
			stale := int64(1)
			for _, h := range []string{primaryHash, hash} {
				b := &poolpb.Block{Algo: poolpb.Algo_ALGO_RXM, Network: network, PoolType: tc.mode, Height: shareHeight,
					Hash: h, PoolId: 72, Difficulty: primaryTarget, Value: &stale, Timestamp: 1700000000, Valid: true}
				if h == hash {
					b.MergeMineChain = &leg
					b.Hash = strings.ToUpper(h)
				}
				if err := leaf.SubmitBlock(ctx, b); err != nil {
					t.Fatal(err)
				}
				if b.MergeMineChain != nil {
					b.Hash = hash
					if err := leaf.SubmitBlock(ctx, b); err != nil {
						t.Fatalf("case-normalized replay: %v", err)
					}
					b.PoolId++
					if err := leaf.SubmitBlock(ctx, b); err == nil || !strings.Contains(err.Error(), "409") {
						t.Fatalf("conflicting block attribution: %v", err)
					}
				}
			}
			blocks, err := adapter.PendingBlocks(ctx, "RXM")
			if err != nil || len(blocks) != 2 || blocks[1].Hash != hash {
				t.Fatalf("pending: %+v, %v", blocks, err)
			}
			primaryID, auxID := blocks[0].ID, blocks[1].ID
			pid := strings.Repeat("1a", 32)
			submit := func(height int64, addr string, finderHash string) {
				t.Helper()
				if err := leaf.SubmitShare(ctx, &poolpb.Share{Algo: poolpb.Algo_ALGO_RXM, Network: network, PoolType: tc.mode,
					Shares: tc.shares, BlockDiff: tc.shares, PaymentAddress: addr, PaymentId: &pid, BlockHeight: height,
					PoolId: 72, TariBlockHash: strings.ToUpper(finderHash),
					Timestamp: 1700000000, FoundBlock: true}); err != nil {
					t.Fatal(err)
				}
			}
			// The block arrived first. A finder at the canonical Tari height
			// must not claim the hash ahead of the legitimate RXM finder.
			if err := leaf.SubmitShare(ctx, &poolpb.Share{Algo: poolpb.Algo_ALGO_RXM, Network: network, PoolType: tc.mode,
				Shares: tc.shares, BlockDiff: tc.shares, PaymentAddress: "wrong-height", BlockHeight: tariHeight,
				PoolId: 72, TariBlockHash: hash, Timestamp: 1700000000, FoundBlock: true}); err == nil || !strings.Contains(err.Error(), "409") {
				t.Fatalf("conflicting finder height: %v", err)
			}
			submit(tariHeight, "wrong-height", "")
			if err := repo.InsertShare(ctx, db.Share{Algo: "RXM", Network: "MAINNET", PoolType: blocks[1].PoolType, BlockHeight: shareHeight,
				Shares: tc.shares, BlockDiff: tc.shares, PaymentAddress: "wrong-network", PoolID: 72, TariBlockHash: hash, Timestamp: 1700000001, FoundBlock: true}, db.HeightPartitionBucketSize); err != nil {
				t.Fatal(err)
			}
			// A mature find with no wallet or no finder remains retryable.
			if r := unlocker.New(adapter, uc).RunOnce(ctx); r.Pending != 2 || r.Errors != 0 {
				t.Fatalf("no wallet: %+v", r)
			}
			wireAuxiliaryReceipt(&uc, cfg, w)
			if r := unlocker.New(adapter, uc).RunOnce(ctx); r.PayoutRetries != 1 || r.Pending != 1 || r.Errors != 0 {
				t.Fatalf("no finder: %+v", r)
			}
			if _, err := repo.GetBlockPayout(ctx, auxID); !errors.Is(err, db.ErrBlockPayoutNotFound) {
				t.Fatalf("premature ledger claim: %v", err)
			}
			submit(shareHeight, "finder", hash)
			// Simulate a retry after losing the ingestion acknowledgment.
			submit(shareHeight, "finder", hash)
			if r := unlocker.New(failAuxiliaryStatus{adapter, auxID}, uc).RunOnce(ctx); r.Errors != 1 || r.Matured != 0 || r.Pending != 1 {
				t.Fatalf("interrupted status write: %+v", r)
			}
			run, err := repo.GetBlockPayout(ctx, auxID)
			if err != nil || run.Status != db.BlockPayoutStatusApplied || run.Reward != reward || run.Height != shareHeight || run.Algo != "RXM" || run.Network != "TESTNET" || run.TotalPaid == nil || *run.TotalPaid != reward {
				t.Fatalf("committed run: %+v, %v", run, err)
			}
			// The durable claim alone suffices to finish the status write
			// once canonical maturity has been reconfirmed.
			uc.AuxiliaryReceipt = nil
			if r := unlocker.New(adapter, uc).RunOnce(ctx); r.Matured != 1 || r.Errors != 0 || r.Pending != 1 {
				t.Fatalf("resume: %+v", r)
			}
			stored, err := repo.GetBlockByID(ctx, auxID)
			if err != nil || !stored.Valid || !stored.Unlocked || stored.Height != shareHeight || stored.Difficulty != primaryTarget {
				t.Fatalf("stored RXM job: %+v, %v", stored, err)
			}
			if _, err := repo.GetBlockPayout(ctx, primaryID); !errors.Is(err, db.ErrBlockPayoutNotFound) {
				t.Fatalf("premature primary claim: %v", err)
			}
			// Now independently confirm Monero against its own RPC and target.
			monero := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					Method string
					Params struct{ Height int64 }
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Method != "get_block_header_by_height" || req.Params.Height != shareHeight {
					http.Error(w, "wrong primary RPC", http.StatusBadRequest)
					return
				}
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":"0","result":{"status":"OK","block_header":{"hash":"%s","height":%d,"depth":120,"reward":%d}}}`, primaryHash, shareHeight, reward)
			}))
			defer monero.Close()
			// For PPLNS a second job completes the longer primary window.
			if tc.mode == poolpb.PoolType_POOL_TYPE_PPLNS {
				submit(shareHeight-100_000, "finder", "")
			}
			primary, _, err := buildUnlockerConfig(config{moneroRPCAddr: monero.URL, unlockerMoneroMaturity: 60}, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			uc.Coins["RXM"] = primary.Coins["RXM"]
			if r := unlocker.New(adapter, uc).RunOnce(ctx); r.Matured != 1 || r.Checked != 1 || r.Errors != 0 {
				t.Fatalf("primary: %+v", r)
			}
			if r := unlocker.New(adapter, uc).RunOnce(ctx); r.Checked != 0 {
				t.Fatalf("duplicate pass: %+v", r)
			}
			for _, unit := range []string{"XTM", "XMR"} {
				family := "tari"
				scale := int64(1)
				if unit == "XMR" {
					family = "monero"
					if tc.mode == poolpb.PoolType_POOL_TYPE_PPS {
						scale = 2
					}
				}
				want := map[string]int64{"finder": tc.miner / scale, family + "-fee": tc.fee / scale, family + "-donation": tc.donation / scale}
				rows, err := repo.PayableBalances(ctx, "RXM", "TESTNET", unit, 1)
				if err != nil || len(rows) != len(want) {
					t.Fatalf("%s rows: %+v, %v", unit, rows, err)
				}
				for _, row := range rows {
					if row.PendingBalance != want[row.PaymentAddress] || (row.PaymentAddress == "finder" && (row.PaymentID == nil || *row.PaymentID != pid)) {
						t.Fatalf("%s got %+v, expected %v", unit, row, want)
					}
				}
			}
		})
	}
}
