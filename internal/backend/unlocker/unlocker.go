// Package unlocker implements the backend's block-maturity poll loop:
// periodically re-checking every pending (valid, not-yet-unlocked)
// block against the real chain via a coin-agnostic
// internal/backend/chain.ChainVerifier, and updating that block's
// valid/unlocked columns once its real chain status is resolved
// (mature+payable, or orphaned+dead). "Unlocked" here means the same
// thing api.go's BlockRecord.Unlocked field already means (see
// internal/backend/api/api.go and migrations/0001_initial_schema.up.sql)
// — this package is simply the first thing in this codebase that
// actually computes and writes that field with a real chain query,
// rather than leaving every submitted block permanently at whatever
// unlocked value the leaf happened to submit (false, in every leaf
// implementation to date — see internal/leaflib's Block wire
// construction, which never sets it).
package unlocker

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/chain"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/metrics"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
)

// Block is the minimal shape the Unlocker needs for one pending block
// row — mirrors db.PendingBlock field-for-field, kept as this
// package's own type (rather than importing internal/backend/db
// directly) for the same dependency-direction reason
// internal/backend/api.ShareRecord/BlockRecord exist (see api.go's
// doc comment): cmd/backend is the only place this package and
// internal/backend/db need to meet.
type Block struct {
	PoolID int32
	// PayoutFinal indicates a terminal ledger entry for this exact block.
	PayoutFinal bool
	ID          int64
	Algo        string
	Network     string
	Hash        string
	Height      int64

	// MergeMineChain mirrors db.PendingBlock.MergeMineChain /
	// internal/proto.Block.merge_mine_chain (see those fields' doc
	// comments) -- nil for the primary/Monero leg of an ALGO_RXM
	// find, or a chain name (e.g. "TARI") for the secondary
	// merge-mined chain's own leg of that same find. RunOnce routes
	// a non-nil-MergeMineChain row to Config.MergeMineChainVerifiers
	// instead of Config.Coins[algo] -- see that field's doc comment.
	MergeMineChain *string

	// PoolType and Difficulty are only needed for the optional
	// PayoutTrigger path below (see Config.PayoutTrigger) —
	// checkBlock's own chain-maturity logic never reads them. They
	// mirror db.PendingBlock's identical fields exactly.
	//
	// Value starts as whatever blocks.value held at submission time
	// (populated from db.PendingBlock, possibly nil), but checkBlock
	// OVERWRITES it with the real, current chain.VerifyResult.Reward
	// from this same poll pass's Verify call before invoking
	// PayoutTrigger — see checkBlock's own comment for why the fresh
	// value is used instead of the stale submission-time one. By the
	// time PayoutTrigger.TriggerPayout runs, Value is always the real,
	// live reward.
	PoolType   string
	Difficulty int64
	Value      *int64

	// InsertedAt is the backend's receipt time from db.PendingBlock.
	// Both the pending age gauge and StuckTimeout use this timestamp.
	// A zero value means that the age is unknown.
	InsertedAt time.Time
}

// PayoutTrigger is invoked once for every block RunOnce/checkBlock
// resolves as matured, BEFORE that block's
// SetBlockStatus(valid=true, unlocked=true) call is made — see
// checkBlock's doc comment for why that ordering is load-bearing and
// not merely cosmetic.
//
// A TriggerPayout error is logged and counted (see
// Config.Metrics.PayoutCyclesTotal / UnlockerOutcomePayoutFailed) and
// DELIBERATELY ABORTS the status write for that block: the block stays
// valid=TRUE, unlocked=FALSE, which is exactly Repository.PendingBlocks'
// own selection predicate, so the next poll pass picks it up and
// retries the whole matured-block path automatically.
//
// This is the opposite of what this package used to do. It previously
// marked the block matured/unlocked FIRST and treated a payout failure
// as an independent failure domain to be logged and forgotten — which
// meant the block immediately dropped out of PendingBlocks and its
// payout was never retried by anything, with no durable marker that it
// was owed. A crash between the two calls lost the payout the same way.
// The only recovery was an operator noticing and running `backend block
// relock` by hand — which, on the old non-idempotent payout path, then
// double-credited every miner a partial run had already paid.
//
// Implementations MUST therefore be idempotent per block: the retry
// above will call TriggerPayout again for a block whose payout may
// already have committed (e.g. the payout succeeded and only the status
// write failed). internal/backend/payout.Calculator is, via the
// `block_payouts` claim ledger — see
// migrations/0013_block_payouts.up.sql.
type PayoutTrigger interface {
	TriggerPayout(ctx context.Context, b Block) error
}

// Repository is the narrow persistence surface Unlocker depends on.
// *db.Repository satisfies this interface as-is (PendingBlocks/
// SetBlockStatus, db/repository.go) via cmd/backend's adapter, exactly
// mirroring api.ShareBlockRepository's role for the ingestion side.
type Repository interface {
	PendingBlocks(ctx context.Context, algo string) ([]Block, error)
	SetBlockStatus(ctx context.Context, id int64, valid, unlocked bool) error
}

// CoinConfig configures one algo's worth of chain verification: which
// ChainVerifier to query, and how many confirmations that coin
// requires before a block is considered mature/payable.
type CoinConfig struct {
	// Verifier performs the real chain query for this algo. Required.
	Verifier chain.ChainVerifier

	// MaturityDepth is the minimum VerifyResult.Confirmations a
	// non-orphaned block needs before Unlocker marks it unlocked. This
	// is a pool-operator-configured value (see cmd/backend's doc
	// comment for the env vars that set it and their placeholder
	// defaults), not something this package hardcodes per coin — real
	// coinbase-maturity/reorg-safety requirements vary by
	// coin/deployment and are an operational decision, not a protocol
	// constant this codebase should bake in silently.
	MaturityDepth int64
}

// CoinbaseVerifier only observes wallet receipts. It has no transfer method.
type CoinbaseVerifier interface {
	ConfirmCoinbase(ctx context.Context, height, reward int64, canonicalOutputs [][]byte) (bool, error)
}

// Config configures an Unlocker.
type Config struct {
	// An unset verifier holds canonical auxiliary finds pending even if
	// native blocks are configured to unlock without calculating payouts.
	AuxiliaryReceipt CoinbaseVerifier

	// Coins maps an algo string (db.ValidAlgos' values: "RXT", "C29",
	// "SHA3X", "RXM") to that algo's CoinConfig. Algos with no entry
	// here are never polled — e.g. a deployment with only a Monero RPC
	// endpoint configured should only set an "RXM" entry, and RXT/C29/
	// SHA3X blocks simply stay pending forever (visible/inspectable in
	// the DB, just never auto-unlocked) until a Tari verifier is
	// configured too.
	//
	// Every ALGO_RXM row -- primary/Monero leg (MergeMineChain nil)
	// AND secondary merge-mined-chain legs (MergeMineChain non-nil)
	// alike -- is returned by one PendingBlocks(ctx, "RXM") call and
	// routed here first; a non-nil MergeMineChain row is then
	// re-routed to MergeMineChainVerifiers instead of this map's
	// "RXM" entry — see checkBlock's doc comment for the exact
	// dispatch order.
	Coins map[string]CoinConfig

	// MergeMineChainVerifiers selects the paying chain for a marked
	// RXM row. Its verifier resolves height by hash. A primary RXM entry
	// with a nil verifier polls these rows without enabling Monero.
	MergeMineChainVerifiers map[string]CoinConfig

	// PollInterval is how often RunLoop re-checks every configured
	// algo's pending blocks. Required to be > 0 for RunLoop (RunOnce
	// ignores it entirely — it always runs exactly one pass).
	PollInterval time.Duration

	// Logf receives one line per notable event (an algo's poll pass
	// summary, or a per-block verification error). Defaults to
	// log.Printf if nil. Exists as a seam so tests can capture output
	// without depending on the log package's global state.
	Logf func(format string, args ...any)

	// PayoutTrigger, if non-nil, is called once for every block a
	// poll pass resolves as matured (see PayoutTrigger's doc comment
	// above). nil means no payout calculation is triggered at all —
	// same "config knob absent -> feature disabled" convention as
	// Coins above; a deployment that hasn't wired
	// internal/backend/payout in yet still gets correct chain-
	// maturity tracking out of this package alone.
	PayoutTrigger PayoutTrigger

	// Metrics, if non-nil, is the metrics.Metrics instance RunOnce
	// increments/observes (unlocker_blocks_total,
	// unlocker_poll_duration_seconds). If nil, metrics are simply
	// not recorded — this package works perfectly well without a
	// Metrics instance, it just loses observability. cmd/backend
	// wires in the same *metrics.Metrics instance the HTTP API
	// serves on GET /metrics, so unlocker/payout metrics show up on
	// that one process-wide endpoint rather than a second one.
	Metrics *metrics.Metrics

	// Debug, if non-nil and enabled, adds verbose [DEBUG]-tagged
	// logging to every RunOnce poll pass -- what was checked (algo,
	// pending count) and what changed (per-block outcome), on top
	// of Logf's existing per-notable-event lines. See
	// internal/leaflib/debuglog.go's doc comment and
	// cmd/backend/main.go's -debug/GCPOOL_DEBUG wiring. nil (the
	// default for every pre-existing caller/test) is a complete
	// no-op.
	Debug *leaflib.DebugLogger

	// StuckTimeout is the minimum age since InsertedAt at which a
	// successful lookup reporting a missing block can mark it invalid
	// and unlocked. A nonpositive duration disables this timeout.
	// Verifier errors, a node behind the requested height, and blocks
	// still accumulating confirmations always remain eligible for retry.
	// The clock starts at receipt even if earlier lookups failed.
	StuckTimeout time.Duration
}

// Unlocker runs Config's poll loop against a Repository.
type Unlocker struct {
	repo Repository
	cfg  Config
	logf func(format string, args ...any)
}

// New constructs an Unlocker. cfg.Coins should be non-empty for this
// to do anything useful, but an empty map is accepted (RunOnce/RunLoop
// simply do nothing) rather than rejected, since "no verifiers
// configured" is a legitimate deployment state (see Config.Coins' doc
// comment), not a caller error.
func New(repo Repository, cfg Config) *Unlocker {
	logf := cfg.Logf
	if logf == nil {
		logf = log.Printf
	}
	return &Unlocker{repo: repo, cfg: cfg, logf: logf}
}

// PassResult summarizes the outcome of one RunOnce call, primarily for
// tests and operational logging.
type PassResult struct {
	Checked  int
	Matured  int
	Orphaned int
	Pending  int
	Errors   int
	// PayoutRetries counts blocks this pass confirmed mature on the
	// real chain but deliberately LEFT PENDING because their payout
	// run did not succeed — see checkBlock's outcomePayoutRetry
	// branch. Such a block is not an Errors (its chain status is
	// settled, not unknown) and is emphatically not Matured (nothing
	// was written for it); it is money owed that the next pass will
	// retry. A steadily non-zero count here means the same block(s)
	// are failing every tick and need a human.
	PayoutRetries int
	// StuckDisabled counts missing blocks marked invalid and unlocked
	// after StuckTimeout. Explicit orphans count toward Orphaned.
	StuckDisabled int
}

// RunOnce verifies each configured algo's pending blocks once. It writes
// status changes for mature blocks after a successful payout, explicit
// orphans, and missing blocks that have reached Config.StuckTimeout.
//
// Every block still pending at the end of this pass (whether because
// checkBlock returned an error or because it genuinely is not yet
// resolved) is also folded into a per-(algo, network) pending-count +
// oldest-pending-age observation (see observePending) — Config.Metrics'
// unlocker_pending_blocks / unlocker_pending_block_oldest_age_seconds
// gauges. This exists specifically so a stuck-pending situation (the
// real "3667 blocks stuck" incident referenced in a prior commit
// message) is visible on GET /metrics without needing a log-grep —
// before this, RunOnce emitted no signal at all for the steady-state
// "still pending" case (see UnlockerOutcome*'s own doc comment on why
// "pending" was deliberately not one of the terminal outcomes
// UnlockerBlocksTotal counts).
func (u *Unlocker) RunOnce(ctx context.Context) PassResult {
	var total PassResult
	for algo, coinCfg := range u.cfg.Coins {
		pollStart := time.Now()
		pending, err := u.repo.PendingBlocks(ctx, algo)
		if err != nil {
			u.logf("unlocker: %s: listing pending blocks: %v", algo, err)
			total.Errors++
			continue
		}
		u.cfg.Debug.Debugf("unlocker: %s: poll pass checking %d pending block(s) (maturity depth %d)", algo, len(pending), coinCfg.MaturityDepth)

		// pendingByNetwork accumulates this pass's still-pending
		// count/oldest-InsertedAt per real network label, so
		// observePending below can reset a network's gauge back to
		// 0 even when every block this pass saw for it resolved
		// (matured/orphaned) -- see seenNetwork's doc comment.
		pendingByNetwork := map[string]*pendingStats{}
		seenNetwork := func(network string) *pendingStats {
			s, ok := pendingByNetwork[network]
			if !ok {
				s = &pendingStats{}
				pendingByNetwork[network] = s
			}
			return s
		}

		for _, b := range pending {
			total.Checked++
			// Recorded up front, before checkBlock resolves this
			// block's outcome, so a network that had pending blocks
			// entering this pass but ended it with zero remaining
			// still gets an explicit 0 observation below rather than
			// simply having no entry (and thus a stale, unreset
			// gauge value) for it.
			seenNetwork(b.Network)

			effectiveCfg, hasVerifier := u.resolveCoinConfig(b)
			if !hasVerifier {
				total.Pending++
				if b.MergeMineChain != nil {
					u.logf("unlocker: %s: block id=%d height=%d hash=%s: no verifier configured for merge-mine chain %q, leaving pending", algo, b.ID, b.Height, b.Hash, *b.MergeMineChain)
				}
				trackPending(seenNetwork(b.Network), b)
				continue
			}

			switch outcome, err := u.checkBlock(ctx, b, effectiveCfg); {
			case err != nil:
				u.logf("unlocker: %s: block id=%d height=%d hash=%s: %v", algo, b.ID, b.Height, b.Hash, err)
				total.Errors++
				u.observeOutcome(algo, metrics.UnlockerOutcomeError)
				// A Verify error leaves the block pending (see
				// checkBlock's decision table) -- still counts here.
				trackPending(seenNetwork(b.Network), b)
			case outcome == outcomeMatured:
				total.Matured++
				u.logf("unlocker: %s: block id=%d height=%d hash=%s: matured, marking unlocked", algo, b.ID, b.Height, b.Hash)
				u.observeOutcome(algo, metrics.UnlockerOutcomeMatured)
			case outcome == outcomePayoutRetry:
				total.PayoutRetries++
				trackPending(seenNetwork(b.Network), b)
				u.observeOutcome(algo, metrics.UnlockerOutcomePayoutFailed)
			case outcome == outcomeOrphaned:
				total.Orphaned++
				u.logf("unlocker: %s: block id=%d height=%d hash=%s: orphaned, marking invalid+unlocked", algo, b.ID, b.Height, b.Hash)
				u.observeOutcome(algo, metrics.UnlockerOutcomeOrphaned)
			case outcome == outcomeStuckDisabled:
				total.StuckDisabled++
				u.logf("unlocker: %s: block id=%d height=%d hash=%s: auto-disabled after %s pending, node reported block missing, marking invalid+unlocked", algo, b.ID, b.Height, b.Hash, u.cfg.StuckTimeout)
				u.observeOutcome(algo, metrics.UnlockerOutcomeStuckDisabled)
			default:
				total.Pending++
				u.cfg.Debug.Debugf("unlocker: %s: block id=%d height=%d hash=%s: still pending, no change", algo, b.ID, b.Height, b.Hash)
				trackPending(seenNetwork(b.Network), b)
			}
		}
		for network, s := range pendingByNetwork {
			u.observePending(algo, network, *s)
		}
		if u.cfg.Metrics != nil {
			u.cfg.Metrics.UnlockerPollDuration.WithLabelValues(algo).Observe(time.Since(pollStart).Seconds())
		}
	}
	return total
}

// observeOutcome increments Config.Metrics.UnlockerBlocksTotal for one
// resolved block, a no-op if no Metrics is configured. outcome is one
// of metrics.UnlockerOutcomeMatured/Orphaned/Error, passed as a plain
// string here to avoid an import cycle concern that doesn't actually
// exist (metrics doesn't import unlocker) — kept as a private helper
// purely to keep RunOnce's switch above readable.
func (u *Unlocker) observeOutcome(algo, outcome string) {
	if u.cfg.Metrics == nil {
		return
	}
	u.cfg.Metrics.UnlockerBlocksTotal.WithLabelValues(algo, outcome).Inc()
}

// pendingStats accumulates RunOnce's per-(algo, network) still-pending
// observation for one poll pass -- see trackPending/observePending.
type pendingStats struct {
	count  int
	oldest time.Time // zero means "no InsertedAt data seen yet"
}

// trackPending folds block b into s: bumps the pending count and
// tracks the OLDEST InsertedAt seen so far (the block that has been
// stuck pending the longest is the one an operator most needs to
// know about). A zero b.InsertedAt (e.g. a test fixture that never
// set it) is deliberately never allowed to become s.oldest -- see
// observePending's own guard against reporting an age derived from a
// zero time.
func trackPending(s *pendingStats, b Block) {
	s.count++
	if b.InsertedAt.IsZero() {
		return
	}
	if s.oldest.IsZero() || b.InsertedAt.Before(s.oldest) {
		s.oldest = b.InsertedAt
	}
}

// observePending sets Config.Metrics' unlocker_pending_blocks gauge
// to s.count and, if s.oldest carries real InsertedAt data, the
// unlocker_pending_block_oldest_age_seconds gauge to how long ago
// that oldest still-pending block was first seen by this backend. A
// no-op if no Metrics is configured. See PROD_HARDENING_REVIEW.md
// finding #11 and RunOnce's own doc comment for why this exists.
func (u *Unlocker) observePending(algo, network string, s pendingStats) {
	if u.cfg.Metrics == nil {
		return
	}
	u.cfg.Metrics.UnlockerPendingBlocks.WithLabelValues(algo, network).Set(float64(s.count))
	var age float64
	if !s.oldest.IsZero() {
		age = max(0, time.Since(s.oldest).Seconds())
	}
	u.cfg.Metrics.UnlockerPendingBlockOldestAgeSeconds.WithLabelValues(algo, network).Set(age)
}

// RunLoop calls RunOnce every cfg.PollInterval until ctx is canceled.
// It never returns an error itself — RunOnce already swallows and logs
// per-algo/per-block failures, since one bad RPC call or one
// out-of-sync row must not take the whole poll loop (and, by
// extension, cmd/backend's process) down.
func (u *Unlocker) RunLoop(ctx context.Context) {
	if u.cfg.PollInterval <= 0 {
		u.logf("unlocker: PollInterval <= 0, RunLoop exiting without polling")
		return
	}
	ticker := time.NewTicker(u.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			u.RunOnce(ctx)
		}
	}
}

// blockOutcome is checkBlock's own decision result.
type blockOutcome int

const (
	outcomePending blockOutcome = iota
	outcomeMatured
	outcomeOrphaned
	// outcomePayoutRetry — the block IS mature on the real chain, but
	// its payout run failed, so nothing was written and the block was
	// deliberately left in the pending queue for the next pass. See
	// checkBlock's decision table.
	outcomePayoutRetry
	// A missing block that timed out gets the same status as an orphan
	// but a distinct log message and metric.
	outcomeStuckDisabled
)

// Only the explicitly supported leg can use a hash-derived height.
func (u *Unlocker) resolveCoinConfig(b Block) (CoinConfig, bool) {
	if b.MergeMineChain != nil {
		if b.Algo != "RXM" || *b.MergeMineChain != "TARI" {
			return CoinConfig{}, false
		}
		cfg, ok := u.cfg.MergeMineChainVerifiers[*b.MergeMineChain]
		return cfg, ok && cfg.Verifier != nil
	}
	cfg, ok := u.cfg.Coins[b.Algo]
	if b.Algo == "RXM" && cfg.Verifier == nil && u.cfg.MergeMineChainVerifiers["TARI"].Verifier != nil {
		return CoinConfig{}, false
	}
	return cfg, ok
}

// checkBlock uses the verifier and maturity depth selected by RunOnce
// for the primary or merge-mined chain. Its decision table follows.
//
//   - A verification error leaves the block pending and reports the error.
//   - A node behind the requested height leaves the block pending.
//   - A missing block stays pending until Config.StuckTimeout permits
//     marking it invalid and unlocked.
//   - An explicit orphan is marked invalid and unlocked immediately.
//   - A canonical block below maturity stays pending regardless of age.
//   - A mature block is unlocked only after any configured payout succeeds.
//
// # Why the payout runs before the status write
//
// `unlocked = TRUE` is this schema's only "this block has been dealt
// with" marker: Repository.PendingBlocks selects `valid = TRUE AND
// unlocked = FALSE`, so setting it is what removes a block from every
// future automatic pass. This code used to set it BEFORE triggering
// the payout and then merely log a payout failure — which meant a
// failed (or crashed-through) payout left the block permanently
// invisible, its miners never credited, and no durable record anywhere
// that anything was owed. Recovery required an operator to notice and
// run `backend block relock` by hand.
//
// Running the payout first inverts that: the terminal marker is only
// ever written once the money side genuinely succeeded, so the two
// possible interruption points are both safe.
//
//   - Payout fails or the process dies during it: no status write, the
//     block is still in PendingBlocks, the next pass retries it. No
//     manual intervention needed, and nothing was credited (the payout
//     itself is one all-or-nothing transaction — see
//     migrations/0013_block_payouts.up.sql).
//   - Payout commits but the status write fails or the process dies
//     before it: the next pass retries, the payout is a recorded no-op
//     (db.ErrBlockPayoutPending's sibling case — the ledger row is
//     APPLIED, so nobody is credited twice), and the status write is
//     simply re-attempted.
//
// The chosen shape is deliberately "don't flip block state to a
// terminal handled condition until the payout genuinely succeeded",
// rather than adding a separate "payout pending" sub-state column: the
// existing (valid=TRUE, unlocked=FALSE) pair ALREADY means exactly
// "mature-or-not, not yet handled", and PendingBlocks already
// re-selects it every tick. A new sub-state would add a second,
// redundant encoding of the same fact plus a second retry loop to
// maintain, and its only advantage over this — not re-querying the
// chain on retry — is one cheap RPC per poll tick per stuck block.
//
// The cost of this shape, stated plainly: a block whose payout fails
// PERMANENTLY (an unsupported PROP pool_type, a reward the chain never
// reports, an unresolved PENDING ledger row) is re-verified and
// re-attempted on every poll tick forever, and stays un-unlocked. That
// is loud (a log line plus unlocker_blocks_total{outcome=
// "payout_failed"} and payout_cycles_total{result="error"} on every
// tick) and it is the correct trade: real money owed to miners must
// not be able to silently disappear because a payout raised an error
// once.
func (u *Unlocker) checkBlock(ctx context.Context, b Block, coinCfg CoinConfig) (blockOutcome, error) {
	if coinCfg.Verifier == nil {
		return outcomePending, fmt.Errorf("no ChainVerifier configured for this algo")
	}

	result, err := coinCfg.Verifier.Verify(ctx, b.Hash, b.Height)
	if err != nil {
		return outcomePending, fmt.Errorf("verify: %w", err)
	}
	if result.NodeBehind {
		return outcomePending, nil
	}
	if !result.Found {
		// The RXM share height says nothing about Tari's tip or how
		// long a missing auxiliary header has been absent on Tari.
		if b.MergeMineChain != nil {
			return outcomePending, nil
		}
		if u.cfg.StuckTimeout <= 0 || b.InsertedAt.IsZero() || time.Since(b.InsertedAt) < u.cfg.StuckTimeout {
			return outcomePending, nil
		}
		if err := u.repo.SetBlockStatus(ctx, b.ID, false, true); err != nil {
			return outcomePending, fmt.Errorf("marking missing block invalid+unlocked after %s: %w", u.cfg.StuckTimeout, err)
		}
		return outcomeStuckDisabled, nil
	}
	if result.Orphaned {
		if err := u.repo.SetBlockStatus(ctx, b.ID, false, true); err != nil {
			return outcomePending, fmt.Errorf("marking orphaned block invalid+unlocked: %w", err)
		}
		return outcomeOrphaned, nil
	}
	if result.Confirmations < coinCfg.MaturityDepth {
		return outcomePending, nil
	}

	if b.MergeMineChain != nil && !b.PayoutFinal {
		if u.cfg.PayoutTrigger == nil || u.cfg.AuxiliaryReceipt == nil {
			return outcomePending, nil
		}
		if result.ChainHeight <= 0 || result.Reward <= 0 || len(result.CanonicalOutputs) == 0 {
			return outcomePending, fmt.Errorf("missing canonical Tari height, reward or outputs")
		}
		if b.PoolType != "SOLO" && result.TargetDifficulty <= 0 {
			return outcomePending, fmt.Errorf("missing adjusted RandomXM target at Tari height %d", result.ChainHeight)
		}
		confirmed, err := u.cfg.AuxiliaryReceipt.ConfirmCoinbase(ctx, result.ChainHeight, result.Reward, result.CanonicalOutputs)
		if err != nil {
			return outcomePending, fmt.Errorf("checking coinbase at Tari height %d: %w", result.ChainHeight, err)
		}
		if !confirmed {
			return outcomePending, nil
		}
		// Only the target changes. Retain the RXM height for share lookup,
		// retention and the durable payout identity.
		b.Difficulty = result.TargetDifficulty
	}

	if u.cfg.PayoutTrigger != nil && !b.PayoutFinal {
		// Use the REAL, CURRENT reward the chain just reported in
		// this same Verify call (result.Reward), not whatever value
		// (if any) blocks.value held at submission time — block
		// rewards can change between submission and maturity, and
		// this is the one, single real chain query this pass makes
		// for this block, so it's the freshest data available. See
		// chain.VerifyResult.Reward's doc comment for the full
		// reasoning.
		b.Value = &result.Reward
		if err := u.cfg.PayoutTrigger.TriggerPayout(ctx, b); err != nil {
			// Do NOT write the status. Leaving the block at
			// valid=TRUE/unlocked=FALSE keeps it in PendingBlocks,
			// so the next poll pass retries this whole path
			// automatically — see this function's doc comment on why
			// that, and not a logged-and-forgotten payout, is the
			// correct handling of money owed.
			u.logf("unlocker: %s: block id=%d height=%d hash=%s: MATURE on chain but its payout FAILED, so it is deliberately left pending (valid=TRUE, unlocked=FALSE) and will be retried on the next poll pass — no miner has been credited for it yet, and it is NOT being silently dropped: %v",
				b.Algo, b.ID, b.Height, b.Hash, err)
			return outcomePayoutRetry, nil
		}
	}

	if err := u.repo.SetBlockStatus(ctx, b.ID, true, true); err != nil {
		// The payout above already committed. That is safe to leave
		// as-is precisely because it is idempotent per block: the
		// next pass re-runs it as a recorded no-op and re-attempts
		// this write.
		return outcomePending, fmt.Errorf("marking matured block unlocked (its payout already applied; the next poll pass will re-attempt this write and re-running the payout is a no-op): %w", err)
	}
	return outcomeMatured, nil
}
