package main

import (
	"context"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/db"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/retention"
)

func TestRetentionRunNetworkAndWindow(t *testing.T) {
	t.Setenv("GCPOOL_DB_DSN", "unused")
	t.Setenv("GCPOOL_NETWORK", "")
	t.Setenv("GCPOOL_RETENTION_BLOCKS", "")
	t.Setenv("GCPOOL_RETENTION_POLL_INTERVAL", "")
	for _, algo := range db.ValidAlgos {
		for _, pool := range db.ValidPoolTypes {
			t.Setenv("GCPOOL_RETENTION_"+algo+"_"+pool+"_BLOCKS", "")
		}
	}

	for _, args := range [][]string{nil, {"-yes"}, {"-network=unknown"}} {
		if _, err := parseRetentionRun(args); err == nil || !strings.Contains(err.Error(), "GCPOOL_NETWORK") {
			t.Fatalf("args %v: expected a network error, got %v", args, err)
		}
	}
	t.Setenv("GCPOOL_NETWORK", "testnet")
	if _, err := parseRetentionRun(nil); err == nil || !strings.Contains(err.Error(), "no retention window") {
		t.Fatalf("retention should be disabled by default, got %v", err)
	}

	t.Setenv("GCPOOL_RETENTION_BLOCKS", "150")
	t.Setenv("GCPOOL_RETENTION_XMR_SOLO_BLOCKS", "50")
	preview, err := parseRetentionRun(nil)
	if err != nil {
		t.Fatal(err)
	}
	if preview.apply || preview.cfg.Network != "TESTNET" || preview.cfg.PollInterval != defaultRetentionPollInterval || len(preview.cfg.Targets) != len(db.ValidAlgos)*len(db.ValidPoolTypes) {
		t.Fatalf("unexpected defaults %+v", preview.cfg)
	}

	opts, err := parseRetentionRun([]string{"-network=MainNet", "-algo=XMR", "-pool-type=SOLO", "-yes"})
	if err != nil {
		t.Fatal(err)
	}
	want := retention.Target{Algo: "XMR", PoolType: "SOLO", RetentionBlocks: 50}
	if !opts.apply || opts.cfg.Network != "MAINNET" || len(opts.cfg.Targets) != 1 || opts.cfg.Targets[0] != want {
		t.Fatalf("unexpected override %+v", opts.cfg)
	}
}

type manualRetentionRepo struct {
	t       *testing.T
	dryRuns []bool
}

func (r *manualRetentionRepo) ChainTipHeight(_ context.Context, algo, network string) (int64, bool, error) {
	if algo != "XMR" || network != "TESTNET" {
		r.t.Fatalf("wrong chain %s/%s", algo, network)
	}
	return 149, true, nil
}

func (r *manualRetentionRepo) ListHeightPartitions(context.Context, string, string) ([]retention.HeightPartition, error) {
	return []retention.HeightPartition{
		{Name: "old", RangeStart: 0, RangeEnd: 100},
		{Name: "recent", RangeStart: 100, RangeEnd: 200},
		{Name: "future", RangeStart: 3000, RangeEnd: 3100},
	}, nil
}

func (r *manualRetentionRepo) RetainPartitions(_ context.Context, algo, pool, network string, cutoff int64, dryRun bool) ([]string, []retention.SkippedPartition, error) {
	if algo != "XMR" || pool != "SOLO" || network != "TESTNET" || cutoff != 100 {
		r.t.Fatalf("wrong target %s/%s on %s or cutoff %d", algo, pool, network, cutoff)
	}
	r.dryRuns = append(r.dryRuns, dryRun)
	return []string{"old"}, nil, nil
}

func TestRetentionRunPreviewAndApply(t *testing.T) {
	repo := &manualRetentionRepo{t: t}
	runner := retention.New(repo, retention.Config{
		Network: "TESTNET",
		Targets: []retention.Target{{Algo: "XMR", PoolType: "SOLO", RetentionBlocks: 50}},
	})
	err := runRetentionPass(context.Background(), runner, false)
	if err == nil || !strings.Contains(err.Error(), "dry run only: would drop 1 partition") {
		t.Fatalf("unexpected preview %v", err)
	}
	if err := runRetentionPass(context.Background(), runner, true); err != nil {
		t.Fatal(err)
	}
	if len(repo.dryRuns) != 2 || !repo.dryRuns[0] || repo.dryRuns[1] {
		t.Fatalf("got preview and apply modes %v", repo.dryRuns)
	}
}
