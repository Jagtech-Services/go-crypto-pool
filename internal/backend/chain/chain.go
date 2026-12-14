// Package chain implements the backend's coin-agnostic block
// verification surface: given a submitted (hash, height) pair for a
// pool-found block, ask the REAL upstream node/daemon whether that
// block genuinely exists on the canonical chain, whether it has since
// been orphaned/reorged away, and how many confirmations (blocks mined
// on top of it) it currently has.
//
// This is the read side of the trust boundary internal/backend/api's
// doc comment describes: the backend accepts a leaf's FoundBlock
// report on faith at ingestion time (POST /api/v1/block), but a block
// is not actually payable until an independent chain query confirms
// it. ChainVerifier is that independent check.
//
// Two production implementations exist, one per coin family this
// codebase's ALGO_* enum spans:
//
//   - TariVerifier (tari.go) handles ALGO_RXT/ALGO_C29/ALGO_SHA3X and
//     the merge-mined Tari leg of ALGO_RXM via a Tari base node.
//   - MoneroVerifier (monero.go) handles primary ALGO_RXM via a monerod
//     JSON-RPC 2.0 get_block_header_by_height call.
//
// Package internal/backend/unlocker is this package's only production
// consumer: it polls pending blocks and calls ChainVerifier.Verify to
// decide when/whether to mark them unlocked (mature+payable) or
// invalid (orphaned).
package chain

import "context"

// VerifyResult is the coin-agnostic outcome of checking one submitted
// (hash, height) pair against a real node/daemon.
type VerifyResult struct {
	// Found means the lookup produced chain evidence for this block.
	// Missing merge-mined headers have no known Tari height, so they
	// cannot be expired by comparing a tip with the submitted RXM height.
	Found bool

	// NodeBehind means the node is still syncing or has yet to reach the
	// requested height. It cannot tell us whether the block is missing.
	NodeBehind bool

	// Orphaned reports whether the submitted hash, despite once being a
	// real block the node had validated, is NOT (or is no longer) part
	// of the node's current canonical/main chain at the verified
	// height — i.e. it was reorged away. Only meaningful when Found is
	// true.
	Orphaned bool

	// Confirmations is the number of blocks the node has mined on top
	// of this one (0 means this block is the current tip). Only
	// meaningful when Found is true and Orphaned is false.
	Confirmations int64

	// CanonicalHash is the hex-encoded hash of whatever block the node
	// currently considers canonical at the verified height — equal to
	// the hash the caller submitted unless Orphaned is true. Populated
	// on a best-effort basis for logging/diagnostics; callers should
	// key their decisions off Orphaned, not off comparing this field
	// themselves.
	CanonicalHash string

	// ChainHeight is the height established by Tari's header and canonical
	// block lookup. For merge-mined Tari it can differ from the RXM job
	// height, which remains the key for selecting shares.
	ChainHeight int64

	// TargetDifficulty is the historical adjusted RandomXM target for a
	// canonical merge-mined Tari block. Zero means unavailable. PPS and
	// PPLNS must wait for a verified target. SOLO does not use it.
	TargetDifficulty int64

	// CanonicalOutputs contains 32-byte output commitments from a matching
	// canonical merge-mined Tari block. Callers must separately confirm
	// wallet ownership and coinbase status before crediting any output.
	CanonicalOutputs [][]byte

	// Reward comes from the current block header lookup. For Tari it
	// includes fees and covers all coinbases. The auxiliary payout must
	// independently establish the pool wallet's share of that total.
	// Only meaningful for a found, canonical block.
	Reward int64
}

// ChainVerifier is the coin-agnostic interface internal/backend/unlocker
// depends on. Each concrete implementation (TariVerifier, MoneroVerifier)
// owns its own real RPC/GRPC wire protocol entirely; this interface's
// only job is to let the unlocker poll loop stay coin-agnostic, exactly
// mirroring internal/leaflib/solo's own NodeClient interface's role for
// block-template fetching.
type ChainVerifier interface {
	// Verify checks a hex-encoded hash at the submitted height. For
	// merge-mined Tari, height is the RXM job height and the verifier
	// resolves the Tari height by hash. A missing block returns Found
	// false and a nil error. Invalid inputs, inconsistent evidence and
	// failures of required RPCs return an error.
	Verify(ctx context.Context, hashHex string, height int64) (VerifyResult, error)
}
