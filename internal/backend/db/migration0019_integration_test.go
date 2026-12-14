// Copyright and license: see repository LICENSE (MIT).
package db_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/db"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestIntegrationMigration0019ExistingAndFuturePartitions(t *testing.T) {
	pool := testPool(t)
	resetSchema(t, pool)
	ctx := t.Context()
	repo := db.NewRepository(pool)
	migrate := func(path string) {
		t.Helper()
		sql, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("applying %s: %v", path, err)
		}
	}

	// Build the actual pre-19 schema, including a height partition
	// created on demand, before inserting rows from the older leaf.
	paths, err := filepath.Glob("migrations/*.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		if filepath.Base(path) >= "0019_" {
			break
		}
		migrate(path)
	}
	const bucket = db.HeightPartitionBucketSize
	const existing, future = bucket + 9, 2*bucket + 9
	if err := db.EnsureHeightPartition(ctx, pool, "RXM", "PPS", existing, bucket); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO shares (algo,network,pool_type,pool_id,block_height,shares,payment_address,
		                     found_block,block_diff,share_timestamp,identifier)
		VALUES ('RXM','TESTNET','PPS',7,$1,11,'old-finder',TRUE,11,1700000001,'worker'),
		       ('RXM','TESTNET','PPS',7,$1,11,'old-finder',TRUE,11,1700000001,'worker'),
		       ('RXM','TESTNET','PPS',7,8,12,'ordinary',FALSE,12,1700000002,'worker'),
		       ('RXT','TESTNET','PPS',7,8,13,'native',TRUE,13,1700000003,'worker')`, existing); err != nil {
		t.Fatal(err)
	}
	migrate("migrations/0019_tari_finder.up.sql")
	legacy, err := repo.SharesAtHeight(ctx, "RXM", "TESTNET", "PPS", existing)
	if err != nil || len(legacy) != 2 {
		t.Fatalf("legacy rows: %+v, err=%v", legacy, err)
	}
	for _, row := range legacy {
		if row.TariBlockHash != "" || !row.FoundBlock || row.PoolID != 7 || row.PaymentAddress != "old-finder" || row.Shares != 11 {
			t.Fatalf("migration changed or attributed a legacy share: %+v", row)
		}
	}

	hash := strings.Repeat("ab", 32)
	for _, tc := range []struct{ miner, hash string }{
		{"native", hash}, {"ordinary", hash}, {"old-finder", strings.ToUpper(hash)}, {"old-finder", hash[:62]},
	} {
		_, err := pool.Exec(ctx, `UPDATE shares SET tari_block_hash = $1 WHERE payment_address = $2`, tc.hash, tc.miner)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23514" {
			t.Fatalf("expected hash check violation for %s/%q, got %v", tc.miner, tc.hash, err)
		}
	}

	// The same replay and conflict rules must hold on partitions
	// already attached at upgrade and on new ones created by InsertShare.
	for _, height := range []int64{existing, future} {
		if height == future {
			hash = strings.Repeat("bc", 32)
		}
		finder := db.Share{
			Algo: "RXM", Network: "TESTNET", PoolType: "PPS", PoolID: 7, BlockHeight: height,
			FoundBlock: true, TariBlockHash: strings.ToUpper(hash), PaymentAddress: "finder", PaymentID: strPtr("0011"),
			Shares: 19, BlockDiff: 20, Timestamp: 1700000004, Identifier: "worker",
		}
		if err := repo.InsertShare(ctx, finder, bucket); err != nil {
			t.Fatalf("first report at %d: %v", height, err)
		}
		finder.TariBlockHash = hash
		if err := repo.InsertShare(ctx, finder, bucket); err != nil {
			t.Fatalf("lowercase replay at %d: %v", height, err)
		}
		for _, tc := range []struct {
			field  string
			change func(*db.Share)
		}{
			{"pool id", func(s *db.Share) { s.PoolID++ }},
			{"share height", func(s *db.Share) { s.BlockHeight-- }},
			{"height partition", func(s *db.Share) { s.BlockHeight += bucket }},
			{"pool type", func(s *db.Share) { s.PoolType = "PPLNS" }},
			{"address", func(s *db.Share) { s.PaymentAddress = "other" }},
			{"payment id", func(s *db.Share) { s.PaymentID = nil }},
			{"shares", func(s *db.Share) { s.Shares++ }},
			{"difficulty", func(s *db.Share) { s.BlockDiff++ }},
		} {
			conflict := finder
			tc.change(&conflict)
			if err := repo.InsertShare(ctx, conflict, bucket); !errors.Is(err, db.ErrConflictingFinder) {
				t.Fatalf("conflicting %s at %d: %v", tc.field, height, err)
			}
		}
		rows, err := repo.SharesAtHeight(ctx, "RXM", "TESTNET", "PPS", height)
		want := 1
		if height == existing {
			want += len(legacy)
		}
		if err != nil || len(rows) != want || rows[0].TariBlockHash != hash || rows[0].PaymentAddress != "finder" ||
			rows[0].PaymentID == nil || *rows[0].PaymentID != "0011" || rows[0].PoolID != 7 || rows[0].Shares != 19 || !rows[0].FoundBlock {
			t.Fatalf("unexpected shares after replay at %d: %+v, err=%v", height, rows, err)
		}
	}

	migrate("migrations/0019_tari_finder.down.sql")
	var indexRemoved bool
	var count, weight int
	err = pool.QueryRow(ctx, `SELECT to_regclass('rxm_tari_finds') IS NULL
		AND to_regclass('uq_blocks_verified_hash') IS NULL, count(*), sum(shares) FROM shares`).Scan(&indexRemoved, &count, &weight)
	if err != nil || !indexRemoved || hasColumn(t, pool, "shares", "tari_block_hash") || count != 6 || weight != 85 {
		t.Fatalf("rollback index removed=%v, rows=%d, weight=%d, err=%v", indexRemoved, count, weight, err)
	}
}

func TestIntegrationMigration0019ConcurrentAttribution(t *testing.T) {
	pool, repo, ctx := freshSchema(t)
	hash := strings.Repeat("de", 32)
	const bucket = db.HeightPartitionBucketSize
	a := db.Share{Algo: "RXM", Network: "TESTNET", PoolType: "PPLNS", PoolID: 1,
		BlockHeight: 11, PaymentAddress: "miner", Shares: 100, BlockDiff: 100,
		Timestamp: 1700000000, FoundBlock: true, TariBlockHash: hash}
	b := a
	b.BlockHeight += bucket
	b.PaymentAddress = "second"
	for _, s := range []db.Share{a, b} {
		if err := db.EnsureHeightPartition(ctx, pool, s.Algo, s.PoolType, s.BlockHeight, bucket); err != nil {
			t.Fatal(err)
		}
	}
	// Concurrent duplicates of one report must all agree. The competing
	// report in a different partition must never add any work.
	start := make(chan struct{})
	results := make(chan error, 8)
	for i := range cap(results) {
		s := []db.Share{a, b}[i%2]
		go func() {
			<-start
			results <- repo.InsertShare(ctx, s, bucket)
		}()
	}
	close(start)
	conflicts := 0
	for range cap(results) {
		if err := <-results; errors.Is(err, db.ErrConflictingFinder) {
			conflicts++
		} else if err != nil {
			t.Errorf("concurrent finder insert: %v", err)
		}
	}
	var n, weight, height int64
	if err := pool.QueryRow(ctx, `SELECT count(*),sum(shares),min(block_height) FROM shares
		WHERE network=$1 AND tari_block_hash=$2`, a.Network, hash).Scan(&n, &weight, &height); err != nil {
		t.Fatal(err)
	}
	if conflicts != 4 || n != 1 || weight != a.Shares {
		t.Fatalf("conflicts=%d, rows=%d, weight=%d", conflicts, n, weight)
	}
	block := db.Block{Algo: a.Algo, Network: a.Network, PoolType: a.PoolType,
		PoolID: a.PoolID, Hash: hash, MergeMineChain: strPtr("TARI"), Height: height + 1, Valid: true}
	if err := repo.InsertBlock(ctx, block); !errors.Is(err, db.ErrConflictingFinder) {
		t.Fatalf("block contradicting an earlier finder: %v", err)
	}
	block.Height = height
	if err := repo.InsertBlock(ctx, block); err != nil {
		t.Fatalf("matching block: %v", err)
	}
	// A later retry must not resurrect pruned work.
	if _, err := pool.Exec(ctx, `DELETE FROM shares WHERE tari_block_hash=$1`, hash); err != nil {
		t.Fatal(err)
	}
	if height == b.BlockHeight {
		a = b
	}
	if err := repo.InsertShare(ctx, a, bucket); !errors.Is(err, db.ErrConflictingFinder) {
		t.Fatalf("reintroduced a retired share: %v", err)
	}
}

func TestIntegrationMigration0019ManualInvalidationBeforeClaim(t *testing.T) {
	pool, repo, ctx := freshSchema(t)
	hash := strings.Repeat("af", 32)
	block := db.Block{Algo: "RXM", Network: "TESTNET", PoolType: "PPS", PoolID: 7, Height: testBlockHeight,
		Hash: strings.ToUpper(hash), MergeMineChain: strPtr("TARI"), Difficulty: 1000, Valid: true, Timestamp: 1700000000}
	if err := repo.InsertBlock(ctx, block); err != nil {
		t.Fatal(err)
	}
	block.Hash = hash
	if err := repo.InsertBlock(ctx, block); err != nil {
		t.Fatalf("lowercase replay: %v", err)
	}
	for _, tc := range []struct {
		field  string
		change func(*db.Block)
	}{
		{"pool id", func(b *db.Block) { b.PoolID++ }},
		{"pool type", func(b *db.Block) { b.PoolType = "SOLO" }},
		{"share height", func(b *db.Block) { b.Height++ }},
	} {
		conflict := block
		tc.change(&conflict)
		if err := repo.InsertBlock(ctx, conflict); !errors.Is(err, db.ErrConflictingFinder) {
			t.Fatalf("conflicting block %s: %v", tc.field, err)
		}
	}
	pending, err := repo.PendingBlocks(ctx, "RXM", "TESTNET")
	if err != nil || len(pending) != 1 || pending[0].Hash != hash || pending[0].PayoutFinal {
		t.Fatalf("unexpected pending blocks: %+v, err=%v", pending, err)
	}
	id := pending[0].ID
	run := testRun(id, []db.BlockCredit{{PayoutBucket: "pps", PaymentAddress: "finder", Amount: 100}})
	run.PoolID, run.Hash, run.MergeMineChain = block.PoolID, hash, block.MergeMineChain

	// Simulate the operator invalidating a block after the poll read it
	// but before the first ledger claim or automatic status write.
	if err := repo.SetBlockStatus(ctx, id, false, true); err != nil {
		t.Fatal(err)
	}
	if err := repo.InsertBlock(ctx, block); err != nil {
		t.Fatalf("retransmission after invalidation: %v", err)
	}
	if _, err := repo.ApplyBlockPayout(ctx, run); err == nil {
		t.Fatal("credited a manually invalidated auxiliary block")
	}
	if err := repo.ResolvePendingBlock(ctx, id, true); err == nil {
		t.Fatal("stale poll overwrote manual invalidation")
	}
	stored, err := repo.GetBlockByID(ctx, id)
	if err != nil || stored.Valid || !stored.Unlocked || stored.Hash != hash {
		t.Fatalf("lost invalidation: %+v, err=%v", stored, err)
	}
	var writes int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM block_payouts)
		+ (SELECT count(*) FROM block_payout_credits) + (SELECT count(*) FROM balance)`).Scan(&writes); err != nil || writes != 0 {
		t.Fatalf("invalidated block left %d claims, credits or balances: %v", writes, err)
	}

	// A deliberate operator relock makes the same claim eligible again.
	if err := repo.SetBlockStatus(ctx, id, true, false); err != nil {
		t.Fatal(err)
	}
	if got, err := repo.ApplyBlockPayout(ctx, run); err != nil || got.AlreadyApplied || got.Currency != "XTM" || got.TotalPaid != 100 {
		t.Fatalf("fresh claim after relock: %+v, err=%v", got, err)
	}
	if err := repo.ResolvePendingBlock(ctx, id, true); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationMigration0019HistoricalHashCase(t *testing.T) {
	pool, repo, ctx := freshSchema(t)
	down, err := os.ReadFile("migrations/0019_tari_finder.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM schema_migrations WHERE version='0019_tari_finder.up.sql'`); err != nil {
		t.Fatal(err)
	}

	// Two old rows can identify one block using different hex case.
	// The real migration runner must stop without deciding which ID wins.
	hash := strings.Repeat("ac", 32)
	leg := strPtr("TARI")
	upperID := insertRXMBlock(t, pool, strings.ToUpper(hash), leg)
	lowerID := insertRXMBlock(t, pool, hash, leg)
	var pgErr *pgconn.PgError
	if err := db.ApplyMigrations(ctx, pool); !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Fatalf("expected historical duplicate to block migration, got %v", err)
	}
	var recorded bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version='0019_tari_finder.up.sql')`).Scan(&recorded); err != nil ||
		recorded || hasColumn(t, pool, "shares", "tari_block_hash") {
		t.Fatalf("partial migration after duplicate: recorded=%v, err=%v", recorded, err)
	}

	// A separate network can legitimately have the same hash. Keep
	// both synthetic identities and check the original uppercase one.
	if _, err := pool.Exec(ctx, `UPDATE blocks SET network = 'MAINNET' WHERE id = $1`, lowerID); err != nil {
		t.Fatal(err)
	}
	if err := db.ApplyMigrations(ctx, pool); err != nil {
		t.Fatal(err)
	}
	original, err := repo.GetBlockByID(ctx, upperID)
	if err != nil || original.Hash != strings.ToUpper(hash) {
		t.Fatalf("historical hash rewritten: %+v, err=%v", original, err)
	}
	original.Hash = hash
	if err := repo.InsertBlock(ctx, original); err != nil {
		t.Fatalf("replay of historical hash: %v", err)
	}
	pending, err := repo.PendingBlocks(ctx, "RXM", "TESTNET")
	if err != nil || len(pending) != 1 || pending[0].ID != upperID || pending[0].Hash != hash {
		t.Fatalf("historical identity on read: %+v, err=%v", pending, err)
	}
	run := testRun(upperID, []db.BlockCredit{{PayoutBucket: "pps", PaymentAddress: "finder", Amount: 100}})
	run.MergeMineChain, run.Hash, run.PoolID = leg, pending[0].Hash, pending[0].PoolID
	if got, err := repo.ApplyBlockPayout(ctx, run); err != nil || got.AlreadyApplied || got.Currency != "XTM" || got.TotalPaid != 100 {
		t.Fatalf("normalized claim against original block: %+v, err=%v", got, err)
	}
}

func TestIntegrationMigration0019PrimaryHashCase(t *testing.T) {
	pool, repo, ctx := freshSchema(t)
	for _, algo := range []string{"RXM", "RXT", "C29", "SHA3X"} {
		t.Run(algo, func(t *testing.T) {
			b := db.Block{Algo: algo, Network: "TESTNET", PoolType: "PPS", PoolID: 42,
				Height: 100, Hash: strings.Repeat("AB", 32), Difficulty: 1_000, Valid: true}
			if err := repo.InsertBlock(ctx, b); err != nil {
				t.Fatal(err)
			}
			b.Hash = strings.ToLower(b.Hash)
			if err := repo.InsertBlock(ctx, b); err != nil {
				t.Fatalf("case-normalized retry: %v", err)
			}
			other := b
			other.PoolID++
			if err := repo.InsertBlock(ctx, other); !errors.Is(err, db.ErrConflictingFinder) {
				t.Fatalf("conflicting primary: %v", err)
			}
			other = b
			other.Network = "MAINNET"
			if err := repo.InsertBlock(ctx, other); err != nil {
				t.Fatalf("independent network: %v", err)
			}
			var count int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM blocks WHERE algo=$1`, algo).Scan(&count); err != nil || count != 2 {
				t.Fatalf("expected one block per network, count=%d, err=%v", count, err)
			}
		})
	}
}
