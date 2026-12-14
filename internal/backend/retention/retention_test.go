package retention

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// fakeRepo is an in-memory Repository test double.
type fakeRepo struct {
	tips       map[string]int64 // key: algo/network
	tipErr     map[string]error
	partitions map[string][]HeightPartition // key: algo+"/"+poolType
	listErr    map[string]error
	dropErr    map[string]error
	dropCalls  []dropCall

	// unresolved, if set for a given target key + partition name,
	// simulates a `blocks` row still unresolved inside that
	// partition's range: RetainPartitions will skip (never drop)
	// that partition and return the given SkippedPartition instead,
	// exactly like the real db.RetainPartitions would.
	unresolved map[string]map[string]SkippedPartition
}

type dropCall struct {
	algo, poolType, network string
	dryRun                  bool
	belowHeight             int64
}

func key(algo, poolType string) string { return algo + "/" + poolType }

func (f *fakeRepo) ChainTipHeight(_ context.Context, algo, network string) (int64, bool, error) {
	k := algo + "/" + network
	h, ok := f.tips[k]
	return h, ok, f.tipErr[k]
}

func (f *fakeRepo) ListHeightPartitions(_ context.Context, algo, poolType string) ([]HeightPartition, error) {
	if err, ok := f.listErr[key(algo, poolType)]; ok {
		return nil, err
	}
	return f.partitions[key(algo, poolType)], nil
}

func (f *fakeRepo) RetainPartitions(_ context.Context, algo, poolType, network string, belowHeight int64, dryRun bool) ([]string, []SkippedPartition, error) {
	f.dropCalls = append(f.dropCalls, dropCall{algo: algo, poolType: poolType, network: network, dryRun: dryRun, belowHeight: belowHeight})
	if err, ok := f.dropErr[key(algo, poolType)]; ok {
		return nil, nil, err
	}
	var dropped []string
	var skipped []SkippedPartition
	var kept []HeightPartition
	for _, p := range f.partitions[key(algo, poolType)] {
		if p.RangeEnd > belowHeight {
			kept = append(kept, p)
			continue
		}
		if sp, ok := f.unresolved[key(algo, poolType)][p.Name]; ok {
			skipped = append(skipped, sp)
			kept = append(kept, p)
			continue
		}
		dropped = append(dropped, p.Name)
	}
	if !dryRun {
		f.partitions[key(algo, poolType)] = kept
	}
	return dropped, skipped, nil
}

func TestRunOnce_DropsOnlyPartitionsFullyBelowCutoff(t *testing.T) {
	repo := &fakeRepo{
		tips: map[string]int64{"RXT/TESTNET": 299999},
		partitions: map[string][]HeightPartition{
			key("RXT", "PPLNS"): {
				{Name: "shares_rxt_pplns_h000000000000", RangeStart: 0, RangeEnd: 100000},
				{Name: "shares_rxt_pplns_h000000100000", RangeStart: 100000, RangeEnd: 200000},
				{Name: "shares_rxt_pplns_h000000200000", RangeStart: 200000, RangeEnd: 300000},
			},
		}}
	r := New(repo, Config{Network: "TESTNET", Targets: []Target{
		{Algo: "RXT", PoolType: "PPLNS", RetentionBlocks: 150000},
	}})

	result := r.RunOnce(context.Background())
	// frontier=300000, cutoff=150000 -> only the [0,100000) bucket
	// (RangeEnd=100000 <= 150000) is fully below cutoff and dropped.
	if result.PartitionsDropped != 1 || result.Errors != 0 || result.TargetsChecked != 1 {
		t.Fatalf("RunOnce: got %+v, want 1 dropped / 0 errors / 1 checked", result)
	}
	if len(repo.dropCalls) != 1 || repo.dropCalls[0].belowHeight != 150000 {
		t.Fatalf("RetainPartitions call: got %+v, want belowHeight=150000", repo.dropCalls)
	}
	remaining := repo.partitions[key("RXT", "PPLNS")]
	if len(remaining) != 2 {
		t.Fatalf("expected 2 partitions to survive, got %d: %+v", len(remaining), remaining)
	}
}

func TestRunOnce_SkipsTargetWithNonPositiveRetention(t *testing.T) {
	repo := &fakeRepo{partitions: map[string][]HeightPartition{
		key("RXT", "PPLNS"): {{Name: "p1", RangeStart: 0, RangeEnd: 100000}},
	}}
	r := New(repo, Config{Network: "TESTNET", Targets: []Target{
		{Algo: "RXT", PoolType: "PPLNS", RetentionBlocks: 0},
	}})

	result := r.RunOnce(context.Background())
	if result.PartitionsDropped != 0 || len(repo.dropCalls) != 0 {
		t.Fatalf("RunOnce: expected no drop calls for a disabled target, got %+v calls=%v", result, repo.dropCalls)
	}
}

func TestRunOnce_NoPartitionsYetIsNotAnError(t *testing.T) {
	repo := &fakeRepo{
		tips:       map[string]int64{"RXT/TESTNET": 100},
		partitions: map[string][]HeightPartition{}}
	r := New(repo, Config{Network: "TESTNET", Targets: []Target{
		{Algo: "RXT", PoolType: "PPLNS", RetentionBlocks: 100000},
	}})

	result := r.RunOnce(context.Background())
	if result.Errors != 0 || result.PartitionsDropped != 0 || len(repo.dropCalls) != 0 {
		t.Fatalf("RunOnce: got %+v, want a no-op pass with zero errors", result)
	}
}

func TestRunOnce_ListErrorIsCountedAndDoesNotPanic(t *testing.T) {
	repo := &fakeRepo{
		tips:       map[string]int64{"RXT/TESTNET": 100},
		partitions: map[string][]HeightPartition{},
		listErr:    map[string]error{key("RXT", "PPLNS"): errors.New("connection reset")},
	}
	r := New(repo, Config{Network: "TESTNET", Targets: []Target{
		{Algo: "RXT", PoolType: "PPLNS", RetentionBlocks: 100000},
	}})

	result := r.RunOnce(context.Background())
	if result.Errors != 1 {
		t.Fatalf("RunOnce: got %+v, want 1 error", result)
	}
}

func TestRunOnce_DropErrorIsCountedAndDoesNotPanic(t *testing.T) {
	repo := &fakeRepo{
		tips: map[string]int64{"RXT/TESTNET": 99999},
		partitions: map[string][]HeightPartition{
			key("RXT", "PPLNS"): {{Name: "p1", RangeStart: 0, RangeEnd: 100000}},
		},
		dropErr: map[string]error{key("RXT", "PPLNS"): errors.New("lock timeout")},
	}
	r := New(repo, Config{Network: "TESTNET", Targets: []Target{
		{Algo: "RXT", PoolType: "PPLNS", RetentionBlocks: 50000},
	}})

	result := r.RunOnce(context.Background())
	if result.Errors != 1 || result.PartitionsDropped != 0 {
		t.Fatalf("RunOnce: got %+v, want 1 error / 0 dropped", result)
	}
}

func TestRunOnce_MultipleTargetsAreIndependent(t *testing.T) {
	repo := &fakeRepo{
		tips: map[string]int64{"RXT/TESTNET": 99999, "RXM/TESTNET": 199999},
		partitions: map[string][]HeightPartition{
			key("RXT", "PPLNS"): {{Name: "p1", RangeStart: 0, RangeEnd: 100000}},
			key("RXM", "SOLO"):  {{Name: "p2", RangeStart: 0, RangeEnd: 100000}, {Name: "p3", RangeStart: 100000, RangeEnd: 200000}},
		}}
	r := New(repo, Config{Network: "TESTNET", Targets: []Target{
		{Algo: "RXT", PoolType: "PPLNS", RetentionBlocks: 200000}, // frontier 100000, window exceeds the frontier, everything survives
		{Algo: "RXM", PoolType: "SOLO", RetentionBlocks: 100000},  // frontier 200000, cutoff 100000: p2 dropped
	}})

	result := r.RunOnce(context.Background())
	if result.TargetsChecked != 2 || result.PartitionsDropped != 1 || result.Errors != 0 {
		t.Fatalf("RunOnce: got %+v, want 2 checked / 1 dropped / 0 errors", result)
	}
	if len(repo.partitions[key("RXT", "PPLNS")]) != 1 {
		t.Fatalf("RXT/PPLNS partition should have survived, got %+v", repo.partitions[key("RXT", "PPLNS")])
	}
	if len(repo.partitions[key("RXM", "SOLO")]) != 1 {
		t.Fatalf("RXM/SOLO should have exactly 1 surviving partition, got %+v", repo.partitions[key("RXM", "SOLO")])
	}
}

// TestRunOnce_SkipsPartitionStillHoldingUnresolvedBlock is the
// regression test for the retention data-loss bug: a partition that
// is otherwise fully below the retention cutoff, but whose height
// range still has an unresolved (`unlocked = FALSE`) `blocks` row, is
// NOT dropped, is reported distinctly in TargetResult.Skipped/
// PassResult.PartitionsSkipped (never counted as an error), and
// increments the new RetentionPartitionsSkippedUnresolvedTotal
// metric — while every OTHER eligible partition for the same target
// still drops normally in the same pass.
func TestRunOnce_SkipsPartitionStillHoldingUnresolvedBlock(t *testing.T) {
	repo := &fakeRepo{
		tips: map[string]int64{"RXT/TESTNET": 299999},
		partitions: map[string][]HeightPartition{
			key("RXT", "PPLNS"): {
				{Name: "shares_rxt_pplns_h000000000000", RangeStart: 0, RangeEnd: 100000},
				{Name: "shares_rxt_pplns_h000000100000", RangeStart: 100000, RangeEnd: 200000},
				{Name: "shares_rxt_pplns_h000000200000", RangeStart: 200000, RangeEnd: 300000},
			},
		},
		unresolved: map[string]map[string]SkippedPartition{
			key("RXT", "PPLNS"): {
				"shares_rxt_pplns_h000000100000": {
					Name: "shares_rxt_pplns_h000000100000", RangeStart: 100000, RangeEnd: 200000,
					BlockID: 42, BlockHeight: 150000,
				},
			},
		},
	}
	m := metrics.New("test")
	r := New(repo, Config{
		Network: "TESTNET",
		Targets: []Target{{Algo: "RXT", PoolType: "PPLNS", RetentionBlocks: 50000}},
		Metrics: m,
	})

	// frontier=300000, cutoff=250000 -> [0,100000) and [100000,200000)
	// are both fully below cutoff and eligible, but the second one has
	// an unresolved block in range and must be skipped, not dropped.
	preview := r.Preview(context.Background())
	if preview.PartitionsSkipped != 1 || len(preview.Targets[0].WouldDrop) != 1 ||
		preview.Targets[0].WouldDrop[0] != "shares_rxt_pplns_h000000000000" {
		t.Fatalf("preview did not protect the unresolved block: %+v", preview)
	}
	result := r.RunOnce(context.Background())
	if result.PartitionsDropped != 1 {
		t.Fatalf("PartitionsDropped: got %d, want 1", result.PartitionsDropped)
	}
	if result.PartitionsSkipped != 1 {
		t.Fatalf("PartitionsSkipped: got %d, want 1", result.PartitionsSkipped)
	}
	if result.Errors != 0 {
		t.Fatalf("Errors: got %d, want 0 (a skip is not an error)", result.Errors)
	}
	if len(result.Targets) != 1 || len(result.Targets[0].Skipped) != 1 {
		t.Fatalf("Targets[0].Skipped: got %+v, want exactly 1 entry", result.Targets)
	}
	sp := result.Targets[0].Skipped[0]
	if sp.Name != "shares_rxt_pplns_h000000100000" || sp.BlockID != 42 || sp.BlockHeight != 150000 {
		t.Fatalf("Skipped[0]: got %+v, want the unresolved partition/block details", sp)
	}

	// The skipped partition must still physically exist afterward
	// (never dropped), while the fully-cleared one is gone and the
	// live one above the cutoff survives untouched.
	remaining := repo.partitions[key("RXT", "PPLNS")]
	if len(remaining) != 2 {
		t.Fatalf("expected 2 partitions to survive (1 skipped + 1 live), got %d: %+v", len(remaining), remaining)
	}
	var sawSkippedPartition bool
	for _, p := range remaining {
		if p.Name == "shares_rxt_pplns_h000000100000" {
			sawSkippedPartition = true
		}
	}
	if !sawSkippedPartition {
		t.Fatalf("expected the skipped partition to still exist, got %+v", remaining)
	}

	if got := testutil.ToFloat64(m.RetentionPartitionsSkippedUnresolvedTotal.WithLabelValues("RXT", "PPLNS")); got != 1 {
		t.Fatalf("RetentionPartitionsSkippedUnresolvedTotal = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.RetentionPartitionsDroppedTotal.WithLabelValues("RXT", "PPLNS")); got != 1 {
		t.Fatalf("RetentionPartitionsDroppedTotal = %v, want 1", got)
	}
}

func TestRunLoop_StopsOnContextCancel(t *testing.T) {
	repo := &fakeRepo{partitions: map[string][]HeightPartition{}}
	r := New(repo, Config{
		Network:      "TESTNET",
		Targets:      []Target{{Algo: "RXT", PoolType: "PPLNS", RetentionBlocks: 100000}},
		PollInterval: time.Millisecond,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	done := make(chan struct{})
	go func() {
		r.RunLoop(ctx)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunLoop did not return after context cancellation")
	}
}

func TestRunLoop_ZeroIntervalExitsImmediately(t *testing.T) {
	repo := &fakeRepo{partitions: map[string][]HeightPartition{}}
	r := New(repo, Config{Network: "TESTNET", Targets: []Target{{Algo: "RXT", PoolType: "PPLNS", RetentionBlocks: 100000}}})

	done := make(chan struct{})
	go func() {
		r.RunLoop(context.Background())
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RunLoop with PollInterval<=0 should return immediately")
	}
}

func TestRetentionFrontier(t *testing.T) {
	for _, tt := range []struct {
		name                string
		tip, window, cutoff int64
		want                int
	}{
		{"tip in a partially filled bucket", 149, 50, 100, 1},
		{"one more height retained", 149, 51, 99, 0},
		{"gap before a future bucket", 400, 50, 150, 1},
		{"first height of new bucket", 100, 1, 100, 1},
		{"maximum tip", math.MaxInt64, 50, math.MaxInt64 - 50, 2},
		{"maximum window", math.MaxInt64, math.MaxInt64, 0, 0},
		{"genesis", 0, 1, 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const k = "RXT/PPLNS"
			repo := &fakeRepo{
				tips: map[string]int64{"RXT/MAINNET": tt.tip},
				partitions: map[string][]HeightPartition{k: {
					{Name: "old", RangeStart: 0, RangeEnd: 100},
					{Name: "recent", RangeStart: 100, RangeEnd: 200},
					{Name: "distant", RangeStart: math.MaxInt64 - 100, RangeEnd: math.MaxInt64},
				}},
			}
			r := New(repo, Config{
				Network: "MAINNET",
				Targets: []Target{{Algo: "RXT", PoolType: "PPLNS", RetentionBlocks: tt.window}},
			})
			preview := r.Preview(context.Background())
			if preview.Errors != 0 || preview.PartitionsDropped != 0 || len(preview.Targets[0].WouldDrop) != tt.want || len(repo.partitions[k]) != 3 {
				t.Fatalf("preview = %+v, remaining = %v", preview, repo.partitions[k])
			}
			applied := r.RunOnce(context.Background())
			if applied.Errors != 0 || applied.PartitionsDropped != tt.want || len(repo.partitions[k]) != 3-tt.want {
				t.Fatalf("apply = %+v, remaining = %v", applied, repo.partitions[k])
			}
			if tt.cutoff == 0 {
				if len(repo.dropCalls) != 0 {
					t.Fatalf("no eligible range, got calls %+v", repo.dropCalls)
				}
				return
			}
			if len(repo.dropCalls) != 2 || !repo.dropCalls[0].dryRun || repo.dropCalls[1].dryRun {
				t.Fatalf("unexpected preview / apply calls %v", repo.dropCalls)
			}
			for _, call := range repo.dropCalls {
				if call.belowHeight != tt.cutoff || call.network != "MAINNET" || call.algo != "RXT" || call.poolType != "PPLNS" {
					t.Errorf("got %+v, want RXT/PPLNS on MAINNET cutoff=%d", call, tt.cutoff)
				}
			}
		})
	}
}

func TestRetentionRequiresOwnTip(t *testing.T) {
	for _, tt := range []struct {
		name       string
		tips       map[string]int64
		err        error
		wantErrors int
	}{
		{"unknown", nil, nil, 0},
		{"different network", map[string]int64{"XMR/TESTNET": 300}, nil, 0},
		{"different algo", map[string]int64{"RXM/MAINNET": 300}, nil, 0},
		{"invalid height", map[string]int64{"XMR/MAINNET": math.MinInt64}, nil, 1},
		{"read failed", map[string]int64{"XMR/MAINNET": 300}, errors.New("query failed"), 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			repo := &fakeRepo{
				tips:       tt.tips,
				tipErr:     map[string]error{"XMR/MAINNET": tt.err},
				partitions: map[string][]HeightPartition{"XMR/SOLO": {{Name: "early", RangeEnd: 100}, {Name: "later", RangeStart: 200, RangeEnd: 300}}},
			}
			var logs strings.Builder
			m := metrics.New("test")
			r := New(repo, Config{
				Network: "MAINNET",
				Targets: []Target{{Algo: "XMR", PoolType: "SOLO", RetentionBlocks: 40}},
				Logf:    func(format string, args ...any) { fmt.Fprintf(&logs, format, args...) },
				Metrics: m,
			})
			for _, run := range []func(context.Context) PassResult{r.Preview, r.RunOnce} {
				logs.Reset()
				result := run(context.Background())
				if result.Errors != tt.wantErrors || len(repo.dropCalls) != 0 || !strings.Contains(logs.String(), "XMR/SOLO on MAINNET") {
					t.Fatalf("result=%+v calls=%v log=%q", result, repo.dropCalls, logs.String())
				}
				if tt.wantErrors == 0 && !strings.Contains(logs.String(), "no recent chain tip in network_state") {
					t.Fatalf("missing tip was not reported: %s", logs.String())
				}
			}
			if got := testutil.ToFloat64(m.RetentionRunErrorsTotal.WithLabelValues("XMR", "SOLO")); got != float64(tt.wantErrors) {
				t.Errorf("scheduled errors = %g, want %d", got, tt.wantErrors)
			}
		})
	}
}

func TestRetentionContinuesAfterTipError(t *testing.T) {
	repo := &fakeRepo{
		tips:   map[string]int64{"C29/MAINNET": 499, "RXM/MAINNET": 499},
		tipErr: map[string]error{"RXT/MAINNET": errors.New("read failed")},
		partitions: map[string][]HeightPartition{
			"C29/SOLO": {{Name: "future", RangeStart: 500, RangeEnd: 600}},
			"RXM/SOLO": {{Name: "old", RangeEnd: 100}, {Name: "recent", RangeStart: 400, RangeEnd: 500}},
		},
	}
	r := New(repo, Config{
		Network: "MAINNET",
		Targets: []Target{
			{Algo: "RXT", PoolType: "SOLO", RetentionBlocks: 50},
			{Algo: "C29", PoolType: "SOLO", RetentionBlocks: 50},
			{Algo: "RXM", PoolType: "SOLO", RetentionBlocks: 50},
		},
	})
	result := r.RunOnce(context.Background())
	if result.Errors != 1 || result.PartitionsDropped != 1 || len(repo.dropCalls) != 1 || repo.dropCalls[0].algo != "RXM" {
		t.Fatalf("got %+v calls=%+v, want only RXM to advance", result, repo.dropCalls)
	}
}
