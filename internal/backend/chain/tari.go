// Copyright and license: see repository LICENSE (MIT).
package chain

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"math"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/Jagtech-Services/go-tari-lib/v3/nodeGRPC"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// tariNodeRPC keeps the nodeGRPC dependency behind a small test seam.
type tariNodeRPC interface {
	GetTipInfo(ctx context.Context) (*tari_generated.TipInfoResponse, error)
	GetHeaderByHash(ctx context.Context, hash []byte) (*tari_generated.BlockHeaderResponse, error)
	GetBlockByHeight(ctx context.Context, heights []uint64) ([]*tari_generated.Block, error)
	GetNetworkDiff(ctx context.Context, height uint64) (*tari_generated.NetworkDifficultyResponse, error)
}

// Only GetTipInfo accepts a context in this subset of go-tari-lib/v3
// v3.2.0. Verify bounds the caller's wait for the other RPCs using
// callWithContext.
type tariNodeRPCAdapter struct{}

func (tariNodeRPCAdapter) GetTipInfo(ctx context.Context) (*tari_generated.TipInfoResponse, error) {
	return nodeGRPC.GetTipInfoCtx(ctx)
}

func (tariNodeRPCAdapter) GetHeaderByHash(ctx context.Context, hash []byte) (*tari_generated.BlockHeaderResponse, error) {
	return nodeGRPC.GetHeaderByHash(hash)
}

func (tariNodeRPCAdapter) GetBlockByHeight(ctx context.Context, heights []uint64) ([]*tari_generated.Block, error) {
	return nodeGRPC.GetBlockByHeight(heights)
}

func (tariNodeRPCAdapter) GetNetworkDiff(ctx context.Context, height uint64) (*tari_generated.NetworkDifficultyResponse, error) {
	return nodeGRPC.GetNetworkDiff(height)
}

// TariVerifier checks native Tari blocks and the auxiliary Tari leg of RXM.
type TariVerifier struct {
	rpc        tariNodeRPC
	mergeMined bool
}

// NewTariVerifier initializes the process-wide nodeGRPC connection.
// Use MergeMinedLeg on this instance to share it with the RXM verifier.
func NewTariVerifier(address string) (*TariVerifier, error) {
	if err := nodeGRPC.InitNodeGRPC(address); err != nil {
		return nil, fmt.Errorf("chain: tari: NewTariVerifier: dialing %s: %w", address, err)
	}
	return &TariVerifier{rpc: tariNodeRPCAdapter{}}, nil
}

// newTariVerifierWithRPC is the test seam: constructs a TariVerifier
// against an injected fake tariNodeRPC instead of the real
// process-wide nodeGRPC singleton.
func newTariVerifierWithRPC(rpc tariNodeRPC) *TariVerifier {
	return &TariVerifier{rpc: rpc}
}

// MergeMinedLeg shares the base node connection with the native verifier
// while keeping the hash-derived Tari height specific to RXM's Tari leg.
func (v *TariVerifier) MergeMinedLeg() ChainVerifier {
	return &TariVerifier{rpc: v.rpc, mergeMined: true}
}

const randomXM = uint64(tari_generated.PowAlgo_POW_ALGOS_RANDOMXM)

func hasRandomXM(header *tari_generated.BlockHeader) bool {
	// RandomXM is enum value zero, also the default for an absent message.
	return header.GetPow() != nil && header.GetPow().GetPowAlgo() == randomXM
}

// adjustedTarget accepts only the historical target the block had to
// clear. Header difficulty is achieved work, and unadjusted network
// difficulty omits same-algorithm backoff. Either would misprice shares.
// Older nodes can omit the adjusted field. In that case SOLO can still
// use the canonical block and the wallet's confirmed reward.
func (v *TariVerifier) adjustedTarget(ctx context.Context, height uint64) (int64, error) {
	diff, err := callWithContext(ctx, func() (*tari_generated.NetworkDifficultyResponse, error) {
		return v.rpc.GetNetworkDiff(ctx, height)
	})
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if err != nil || diff.GetHeight() != height || diff.GetPowAlgo() != randomXM {
		return 0, nil
	}
	adjusted := diff.GetAdjustedDifficulty()
	if adjusted > math.MaxInt64 {
		return 0, nil
	}
	return int64(adjusted), nil
}

// Verify establishes a block's identity by hash, then checks the canonical
// block at that height. A known hash can still belong to an orphan. Native
// submissions must match the submitted Tari height. For a merge-mined
// submission the leaf only knows the RXM job height and Tari hash.
func (v *TariVerifier) Verify(ctx context.Context, hashHex string, height int64) (VerifyResult, error) {
	if v.mergeMined && (height <= 0 || len(hashHex) != 64) {
		return VerifyResult{}, fmt.Errorf("chain: tari: merge-mined blocks need a positive RXM height and a 32-byte hash")
	}
	if height < 0 {
		return VerifyResult{}, fmt.Errorf("chain: tari: height must be non-negative, got %d", height)
	}
	hashBytes, err := hex.DecodeString(hashHex)
	if err != nil {
		return VerifyResult{}, fmt.Errorf("chain: tari: hash %q is not valid hex: %w", hashHex, err)
	}

	headerResp, err := callWithContext(ctx, func() (*tari_generated.BlockHeaderResponse, error) {
		return v.rpc.GetHeaderByHash(ctx, hashBytes)
	})
	if err != nil {
		// A ctx cancellation/deadline (see callWithContext) is not a
		// GRPC status error, so isTariNotFound below correctly
		// returns false for it and it falls through to the generic
		// wrapped error path -- exactly what should happen: "ctx
		// gave up waiting" must never be silently treated the same
		// as "the base node confirmed it doesn't have this block".
		if isTariNotFound(err) {
			if v.mergeMined {
				// Without the header we have no Tari height to compare to a tip.
				return VerifyResult{}, nil
			}
			// A node still syncing to this height cannot provide the
			// missing-block evidence needed to expire an old submission.
			tip, tipErr := v.rpc.GetTipInfo(ctx)
			if tipErr != nil {
				return VerifyResult{}, fmt.Errorf("chain: tari: checking tip after missing header: %w", tipErr)
			}
			if tip.GetMetadata() == nil {
				return VerifyResult{}, fmt.Errorf("chain: tari: missing tip metadata after missing header")
			}
			behind := !tip.GetInitialSyncAchieved() || tip.GetMetadata().GetBestBlockHeight() < uint64(height)
			return VerifyResult{NodeBehind: behind}, nil
		}
		return VerifyResult{}, fmt.Errorf("chain: tari: GetHeaderByHash(%s): %w", hashHex, err)
	}
	submitted := headerResp.GetHeader()
	if len(hashBytes) == 0 || !bytes.Equal(submitted.GetHash(), hashBytes) {
		return VerifyResult{}, fmt.Errorf("chain: tari: missing or mismatched header for %s", hashHex)
	}
	chainHeight := submitted.GetHeight()
	var target int64
	if v.mergeMined {
		// GetNetworkDiff(0) requests the current tip.
		if chainHeight == 0 || chainHeight > math.MaxInt64 || !hasRandomXM(submitted) {
			return VerifyResult{}, fmt.Errorf("chain: tari: invalid RandomXM header for %s at height %d", hashHex, chainHeight)
		}
		// Difficulty is keyed by height only. Check canonical identity
		// last so a competing block during this lookup cannot be paid.
		target, err = v.adjustedTarget(ctx, chainHeight)
		if err != nil {
			return VerifyResult{}, fmt.Errorf("chain: tari: GetNetworkDiff(height=%d): %w", chainHeight, err)
		}
	} else if chainHeight != uint64(height) {
		return VerifyResult{}, fmt.Errorf("chain: tari: GetHeaderByHash(%s) returned a header at height %d, but the block was submitted as height %d — refusing to guess which is right",
			hashHex, chainHeight, height)
	}

	canonicalBlocks, err := callWithContext(ctx, func() ([]*tari_generated.Block, error) {
		return v.rpc.GetBlockByHeight(ctx, []uint64{chainHeight})
	})
	if err != nil {
		return VerifyResult{}, fmt.Errorf("chain: tari: GetBlocks(height=%d): %w", chainHeight, err)
	}

	// Exactly one height was requested. An incomplete or inconsistent
	// stream cannot establish that a competing block won that height.
	if len(canonicalBlocks) != 1 {
		return VerifyResult{}, fmt.Errorf("chain: tari: expected one canonical block at height %d, got %d", chainHeight, len(canonicalBlocks))
	}
	block := canonicalBlocks[0]
	header := block.GetHeader()
	if header.GetHeight() != chainHeight || len(header.GetHash()) != len(hashBytes) {
		return VerifyResult{}, fmt.Errorf("chain: tari: missing or inconsistent canonical header at height %d", chainHeight)
	}
	result := VerifyResult{
		Found:         true,
		ChainHeight:   int64(chainHeight),
		CanonicalHash: hex.EncodeToString(header.GetHash()),
		Orphaned:      !bytes.Equal(header.GetHash(), hashBytes),
	}
	if result.Orphaned {
		// A competing block may have been mined with a different algorithm.
		return result, nil
	}
	if headerResp.GetConfirmations() > math.MaxInt64 || headerResp.GetReward() > math.MaxInt64 {
		return VerifyResult{}, fmt.Errorf("chain: tari: confirmation count or reward exceeds int64 at height %d", chainHeight)
	}
	if v.mergeMined {
		if !hasRandomXM(header) || headerResp.GetReward() == 0 {
			return VerifyResult{}, fmt.Errorf("chain: tari: missing RandomXM proof or reward for canonical block at height %d", chainHeight)
		}
		result.TargetDifficulty = target
		for _, output := range block.GetBody().GetOutputs() {
			if commitment := output.GetCommitment(); len(commitment) == 32 {
				result.CanonicalOutputs = append(result.CanonicalOutputs, bytes.Clone(commitment))
			}
		}
	}
	result.Confirmations = int64(headerResp.GetConfirmations())
	result.Reward = int64(headerResp.GetReward())
	return result, nil
}

// callWithContext bounds the wait for SDK methods without a context
// parameter. Cancellation unblocks the caller, but the underlying RPC
// keeps running until it returns. The buffered channel lets it exit
// even if the caller has already returned.
func callWithContext[T any](ctx context.Context, fn func() (T, error)) (T, error) {
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}
	type result struct {
		val T
		err error
	}
	ch := make(chan result, 1)
	go func() {
		val, err := fn()
		ch <- result{val: val, err: err}
	}()
	select {
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	case r := <-ch:
		return r.val, r.err
	}
}

// isTariNotFound reports whether err is the GRPC status this base
// node returns for a hash it has never seen (pruned, unknown, or
// simply not yet propagated to it) — codes.NotFound is the real,
// standard GRPC status the tari base node's GetHeaderByHash handler
// returns for that case. Treating this as "not found" rather than a
// hard error mirrors this package's documented ChainVerifier contract
// (chain.go): a genuinely-not-yet-visible block is expected steady
// state, not a failure.
func isTariNotFound(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	return st.Code() == codes.NotFound
}
