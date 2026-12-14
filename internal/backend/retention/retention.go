// Package retention implements the backend's shares-retention/cleanup
// poll loop: periodically dropping whole `shares` block_height leaf
// partitions that have aged out of a configured retention window, for
// every (algo, pool_type) combination an operator has opted into.
// Only partitions at or below the recorded tip for that exact algorithm
// and network can advance the cutoff.
//
// This is deliberately a PARTITION-DROP design, never row-level
// DELETE — see internal/backend/db/partition.go's RetainPartitions
// (the mechanism this package turns into a scheduled policy) and
// internal/backend/db/README.md's "Retention model for shares"
// section for why: `shares` is already declaratively partitioned
// LIST(algo) -> LIST(pool_type) -> RANGE(block_height), so an entire
// aged-out block_height bucket can be discarded with one fast
// DROP TABLE (a catalog operation) instead of a row-by-row DELETE that
// would have to visit, WAL-log, and vacuum every dead tuple. On a
// pool ingesting real share volume, that difference is the whole
// reason this package exists instead of a cron'd `DELETE FROM shares
// WHERE block_height < ...`.
//
// Mirrors the structure of internal/backend/unlocker (poll loop over
// a fixed target set, RunOnce/RunLoop split, narrow Repository
// interface, own local types instead of importing internal/backend/db
// directly — cmd/backend is the only place this package and db need
// to meet, via the adapter it defines).
//
// A pending block protects the bucket containing its winning shares.
// PPLNS payouts can also need shares in any earlier bucket.
package retention

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/metrics"
)

// Target names one (algo, pool_type) combination this job should
// retain/clean up, and how far back (in block-height units) live data
// must reach before an older partition is eligible to be dropped.
type Target struct {
	Algo     string
	PoolType string

	// RetentionBlocks counts heights to keep through the recorded tip,
	// inclusive. Whole buckets that overlap this window survive.
	// Nonpositive windows disable retention for the target.
	RetentionBlocks int64
}

// Repository is the narrow persistence surface Runner depends on.
type Repository interface {
	// ChainTipHeight reads network_state for this exact algorithm and
	// network. Missing or stale state returns ok=false.
	ChainTipHeight(ctx context.Context, algo, network string) (height int64, ok bool, err error)

	ListHeightPartitions(ctx context.Context, algo, poolType string) ([]HeightPartition, error)

	// RetainPartitions checks whole partitions ending at or below the
	// cutoff. Both modes protect other networks and unresolved blocks.
	// A dry run returns eligible names without changing the database.
	RetainPartitions(ctx context.Context, algo, poolType, network string, belowHeight int64, dryRun bool) (names []string, skipped []SkippedPartition, err error)
}

// HeightPartition contains the bucket name and bounds used for the cutoff.
type HeightPartition struct {
	Name       string
	RangeStart int64
	RangeEnd   int64
}

// SkippedPartition names an otherwise eligible bucket and the first
// unresolved block whose payout may need shares from it.
type SkippedPartition struct {
	Name       string
	RangeStart int64
	RangeEnd   int64

	BlockID     int64
	BlockHeight int64
}

// Config configures a Runner.
type Config struct {
	// Network is the backend's configured network, in database form.
	Network string

	// Targets is the fixed set of (algo, pool_type, retention
	// window) combinations this job manages. A combination with no
	// entry here is never touched — same "config knob absent means
	// feature disabled for that slice" convention as
	// unlocker.Config.Coins.
	Targets []Target

	// PollInterval is how often RunLoop re-evaluates every target.
	// Required to be > 0 for RunLoop (RunOnce ignores it entirely —
	// it always runs exactly one pass over every target).
	PollInterval time.Duration

	// Logf receives one line per notable event (a target's pass
	// summary, or a per-target drop/list error). Defaults to
	// log.Printf if nil.
	Logf func(format string, args ...any)

	// Metrics, if non-nil, is the metrics.Metrics instance RunOnce
	// records retention_partitions_dropped_total/
	// retention_partitions_skipped_unresolved_total/
	// retention_run_duration_seconds/retention_run_errors_total on.
	// If nil, metrics are simply not recorded.
	Metrics *metrics.Metrics
}

// Runner runs Config's retention poll loop against a Repository.
type Runner struct {
	repo Repository
	cfg  Config
	logf func(format string, args ...any)
}

// New constructs a Runner. cfg.Targets should be non-empty for this to
// do anything useful, but an empty slice is accepted (RunOnce/RunLoop
// simply do nothing) rather than rejected — "no retention targets
// configured" is a legitimate deployment state (an operator who wants
// to keep shares forever), not a caller error.
func New(repo Repository, cfg Config) *Runner {
	logf := cfg.Logf
	if logf == nil {
		logf = log.Printf
	}
	return &Runner{repo: repo, cfg: cfg, logf: logf}
}

// TargetResult summarizes the outcome of one target's evaluation
// within a single RunOnce pass.
type TargetResult struct {
	Algo     string
	PoolType string
	Dropped  []string

	// WouldDrop is populated only by Preview.
	WouldDrop []string

	// Skipped lists every partition this target's pass found
	// otherwise eligible to drop but did NOT drop because a
	// pending payout may need its shares — see
	// SkippedPartition's doc comment. This is expected, healthy
	// behavior (a genuinely pending block, or one stuck retrying a
	// failed payout forever), never counted as an Err.
	Skipped []SkippedPartition

	Err error
}

// PassResult summarizes the outcome of one RunOnce call, primarily for
// tests and operational logging.
type PassResult struct {
	TargetsChecked    int
	PartitionsDropped int

	// PartitionsSkipped is the total count of partitions skipped
	// across every target in this pass because an unresolved
	// block may need them — see TargetResult.Skipped. Not an error
	// count: a skip here is expected, healthy behavior, distinct
	// from both "dropped" and "errored".
	PartitionsSkipped int

	Errors  int
	Targets []TargetResult
}

// RunOnce applies one retention pass. Each target gets its own recorded
// chain tip and partition frontier. An unavailable tip never authorizes a
// drop, even when another algorithm or network has a known tip.
func (r *Runner) RunOnce(ctx context.Context) PassResult {
	return r.runOnce(ctx, false)
}

// Preview performs the same checks as RunOnce without dropping partitions
// or updating scheduled-run metrics.
func (r *Runner) Preview(ctx context.Context) PassResult {
	return r.runOnce(ctx, true)
}

func (r *Runner) runOnce(ctx context.Context, dryRun bool) PassResult {
	var total PassResult
	for _, target := range r.cfg.Targets {
		total.TargetsChecked++
		start := time.Now()
		tr := r.runTarget(ctx, target, dryRun)
		total.Targets = append(total.Targets, tr)
		if tr.Err != nil {
			total.Errors++
			r.logf("retention: %s/%s on %s: %v", target.Algo, target.PoolType, r.cfg.Network, tr.Err)
		}
		total.PartitionsDropped += len(tr.Dropped)
		total.PartitionsSkipped += len(tr.Skipped)
		for _, sp := range tr.Skipped {
			r.logf("retention: %s/%s: partition %s NOT dropped (block id=%d height=%d still unresolved, unlocked=false)",
				target.Algo, target.PoolType, sp.Name, sp.BlockID, sp.BlockHeight)
		}
		if dryRun || r.cfg.Metrics == nil || target.RetentionBlocks <= 0 {
			continue
		}
		r.observeRun(target.Algo, target.PoolType, tr.Err == nil, time.Since(start))
		if len(tr.Skipped) > 0 {
			r.cfg.Metrics.RetentionPartitionsSkippedUnresolvedTotal.WithLabelValues(target.Algo, target.PoolType).Add(float64(len(tr.Skipped)))
		}
		if len(tr.Dropped) > 0 {
			r.cfg.Metrics.RetentionPartitionsDroppedTotal.WithLabelValues(target.Algo, target.PoolType).Add(float64(len(tr.Dropped)))
		}
	}
	return total
}

func (r *Runner) runTarget(ctx context.Context, target Target, dryRun bool) TargetResult {
	algo, poolType, network := target.Algo, target.PoolType, r.cfg.Network
	tr := TargetResult{Algo: algo, PoolType: poolType}
	if target.RetentionBlocks <= 0 {
		r.logf("retention: %s/%s: retention disabled for this target", algo, poolType)
		return tr
	}
	tip, ok, err := r.repo.ChainTipHeight(ctx, algo, network)
	if err != nil {
		tr.Err = fmt.Errorf("reading chain tip (dropping nothing): %w", err)
		return tr
	}
	if !ok {
		r.logf("retention: %s/%s on %s: no recent chain tip in network_state, skipping target", algo, poolType, network)
		return tr
	}
	if tip < 0 {
		tr.Err = fmt.Errorf("invalid chain tip %d in network_state, dropping nothing", tip)
		return tr
	}

	partitions, err := r.repo.ListHeightPartitions(ctx, algo, poolType)
	if err != nil {
		tr.Err = fmt.Errorf("listing partitions: %w", err)
		return tr
	}

	// A share can create a bucket far ahead of the chain. Ignore such
	// buckets entirely, including when this pool stopped receiving shares
	// long before the tip. Never advance past the last plausible bucket.
	var frontier int64
	for _, p := range partitions {
		if p.RangeStart <= tip && p.RangeEnd > frontier {
			frontier = p.RangeEnd
		}
	}
	// RangeEnd is exclusive and tip is inclusive. The comparison proves
	// tip+1 fits in int64 even when the recorded height is MaxInt64.
	if frontier > tip {
		frontier = tip + 1
	}
	if frontier <= target.RetentionBlocks {
		if dryRun {
			r.logf("retention: %s/%s on %s: frontier=%d retention_blocks=%d, would drop 0 partitions", algo, poolType, network, frontier, target.RetentionBlocks)
		}
		return tr
	}
	cutoff := frontier - target.RetentionBlocks
	names, skipped, err := r.repo.RetainPartitions(ctx, algo, poolType, network, cutoff, dryRun)
	tr.Skipped = skipped
	if dryRun {
		tr.WouldDrop = names
		r.logf("retention: %s/%s on %s: frontier=%d retention_blocks=%d cutoff=%d: would drop %d partition(s): %v",
			algo, poolType, network, frontier, target.RetentionBlocks, cutoff, len(names), names)
	} else {
		tr.Dropped = names
		if len(names) > 0 {
			r.logf("retention: %s/%s on %s: frontier=%d retention_blocks=%d cutoff=%d: dropped %d partition(s): %v",
				algo, poolType, network, frontier, target.RetentionBlocks, cutoff, len(names), names)
		}
	}
	if err != nil {
		tr.Err = fmt.Errorf("retention below height %d: %w", cutoff, err)
	}
	return tr
}

// observeRun records retention_run_duration_seconds and (on failure)
// retention_run_errors_total for one target's evaluation, a no-op if
// no Metrics is configured.
func (r *Runner) observeRun(algo, poolType string, ok bool, d time.Duration) {
	if r.cfg.Metrics == nil {
		return
	}
	r.cfg.Metrics.RetentionRunDuration.WithLabelValues(algo, poolType).Observe(d.Seconds())
	if !ok {
		r.cfg.Metrics.RetentionRunErrorsTotal.WithLabelValues(algo, poolType).Inc()
	}
}

// RunLoop calls RunOnce every cfg.PollInterval until ctx is canceled.
// It never returns an error itself — RunOnce already swallows and logs
// per-target failures, since one bad list/drop call must not take the
// whole poll loop (and, by extension, cmd/backend's process) down.
func (r *Runner) RunLoop(ctx context.Context) {
	if r.cfg.PollInterval <= 0 {
		r.logf("retention: PollInterval <= 0, RunLoop exiting without polling")
		return
	}
	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.RunOnce(ctx)
		}
	}
}
