// Copyright and license: see repository LICENSE (MIT).
package chain

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeTariRPC is an in-memory tariNodeRPC test double.
type fakeTariRPC struct {
	tip        *tari_generated.TipInfoResponse
	tipErr     error
	header     *tari_generated.BlockHeaderResponse
	headerErr  error
	blocksByHt map[uint64][]*tari_generated.Block
	blocksErr  error
	diff       *tari_generated.NetworkDifficultyResponse
	diffErr    error
	gotHash    []byte
	gotHeights []uint64
	diffHeight uint64
	askedTip   bool
}

func (f *fakeTariRPC) GetTipInfo(context.Context) (*tari_generated.TipInfoResponse, error) {
	f.askedTip = true
	return f.tip, f.tipErr
}

func (f *fakeTariRPC) GetNetworkDiff(_ context.Context, height uint64) (*tari_generated.NetworkDifficultyResponse, error) {
	f.diffHeight = height
	return f.diff, f.diffErr
}

func (f *fakeTariRPC) GetHeaderByHash(_ context.Context, hash []byte) (*tari_generated.BlockHeaderResponse, error) {
	f.gotHash = hash
	if f.headerErr != nil {
		return nil, f.headerErr
	}
	return f.header, nil
}

func (f *fakeTariRPC) GetBlockByHeight(_ context.Context, heights []uint64) ([]*tari_generated.Block, error) {
	f.gotHeights = heights
	if f.blocksErr != nil {
		return nil, f.blocksErr
	}
	if len(heights) != 1 {
		return nil, errors.New("fakeTariRPC only supports single-height lookups")
	}
	return f.blocksByHt[heights[0]], nil
}

func blockWithHash(hashHex string, height uint64) *tari_generated.Block {
	h, _ := hex.DecodeString(hashHex)
	return &tari_generated.Block{Header: &tari_generated.BlockHeader{Hash: h, Height: height}}
}

func TestTariVerifier_CanonicalAndConfirmed(t *testing.T) {
	hashHex := "aabbccdd"
	hashBytes, _ := hex.DecodeString(hashHex)
	rpc := &fakeTariRPC{
		header: &tari_generated.BlockHeaderResponse{
			Header:        &tari_generated.BlockHeader{Hash: hashBytes, Height: 100},
			Confirmations: 12,
			Reward:        60000000,
		},
		blocksByHt: map[uint64][]*tari_generated.Block{100: {blockWithHash(hashHex, 100)}},
	}
	v := newTariVerifierWithRPC(rpc)

	got, err := v.Verify(context.Background(), hashHex, 100)
	if err != nil {
		t.Fatalf("Verify: unexpected error: %v", err)
	}
	if !got.Found || got.Orphaned {
		t.Fatalf("Verify: got Found=%v Orphaned=%v, want Found=true Orphaned=false", got.Found, got.Orphaned)
	}
	if got.Confirmations != 12 {
		t.Fatalf("Verify: got Confirmations=%d, want 12", got.Confirmations)
	}
	if got.Reward != 60000000 {
		t.Fatalf("Verify: got Reward=%d, want 60000000 (from the real BlockHeaderResponse.Reward field, the SAME real GetHeaderByHash call already made for hash/confirmation checking -- no extra RPC)", got.Reward)
	}
	if hex.EncodeToString(rpc.gotHash) != hashHex {
		t.Fatalf("Verify: GetHeaderByHash called with hash %x, want %s", rpc.gotHash, hashHex)
	}
}

func TestTariVerifier_Orphaned(t *testing.T) {
	submittedHash := "aabbccdd"
	canonicalHash := "11223344"
	hashBytes, _ := hex.DecodeString(submittedHash)
	rpc := &fakeTariRPC{
		header: &tari_generated.BlockHeaderResponse{
			Header:        &tari_generated.BlockHeader{Hash: hashBytes, Height: 100},
			Confirmations: 3,
		},
		blocksByHt: map[uint64][]*tari_generated.Block{100: {blockWithHash(canonicalHash, 100)}},
	}
	v := newTariVerifierWithRPC(rpc)

	got, err := v.Verify(context.Background(), submittedHash, 100)
	if err != nil {
		t.Fatalf("Verify: unexpected error: %v", err)
	}
	if !got.Found || !got.Orphaned {
		t.Fatalf("Verify: got Found=%v Orphaned=%v, want Found=true Orphaned=true", got.Found, got.Orphaned)
	}
	if got.CanonicalHash != canonicalHash {
		t.Fatalf("Verify: got CanonicalHash=%s, want %s", got.CanonicalHash, canonicalHash)
	}
}

func TestTariVerifier_NotFound(t *testing.T) {
	tip := func(height uint64, synced bool) *tari_generated.TipInfoResponse {
		return &tari_generated.TipInfoResponse{
			InitialSyncAchieved: synced,
			Metadata:            &tari_generated.MetaData{BestBlockHeight: height},
		}
	}
	for _, tc := range []struct {
		name            string
		tip             *tari_generated.TipInfoResponse
		tipErr          error
		behind, wantErr bool
	}{
		{"at height", tip(100, true), nil, false, false},
		{"below height", tip(99, true), nil, true, false},
		{"sync in progress", tip(101, false), nil, true, false},
		{"tip unavailable", nil, errors.New("offline"), false, true},
		{"no metadata", &tari_generated.TipInfoResponse{}, nil, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpc := &fakeTariRPC{headerErr: status.Error(codes.NotFound, "no such header"), tip: tc.tip, tipErr: tc.tipErr}
			got, err := newTariVerifierWithRPC(rpc).Verify(t.Context(), "aabbccdd", 100)
			if (err != nil) != tc.wantErr || got.Found || got.NodeBehind != tc.behind {
				t.Fatalf("unexpected result for missing header: %+v, err=%v", got, err)
			}
		})
	}
}

func TestTariVerifier_OtherRPCErrorPropagates(t *testing.T) {
	rpc := &fakeTariRPC{headerErr: status.Error(codes.Unavailable, "base node unreachable")}
	v := newTariVerifierWithRPC(rpc)

	_, err := v.Verify(context.Background(), "aabbccdd", 100)
	if err == nil {
		t.Fatal("Verify: expected an error for a non-NotFound RPC failure, got nil")
	}
}

func TestTariVerifier_HeightMismatchIsAnError(t *testing.T) {
	hashHex := "aabbccdd"
	hashBytes, _ := hex.DecodeString(hashHex)
	rpc := &fakeTariRPC{
		header: &tari_generated.BlockHeaderResponse{
			Header: &tari_generated.BlockHeader{Hash: hashBytes, Height: 200},
		},
	}
	v := newTariVerifierWithRPC(rpc)

	_, err := v.Verify(context.Background(), hashHex, 100)
	if err == nil {
		t.Fatal("Verify: expected an error when the returned header's height does not match the submitted height")
	}
}

func TestTariVerifier_InvalidHex(t *testing.T) {
	v := newTariVerifierWithRPC(&fakeTariRPC{})
	if _, err := v.Verify(context.Background(), "not-hex", 1); err == nil {
		t.Fatal("Verify: expected an error for non-hex hash input")
	}
}

func TestTariVerifier_NegativeHeight(t *testing.T) {
	v := newTariVerifierWithRPC(&fakeTariRPC{})
	if _, err := v.Verify(context.Background(), "aabbccdd", -1); err == nil {
		t.Fatal("Verify: expected an error for a negative height")
	}
}

// blockingTariRPC exercises the caller-side deadline independently
// of whether a particular adapter honors its context.
type blockingTariRPC struct {
	fakeTariRPC
	release chan struct{}
}

func (f *blockingTariRPC) GetHeaderByHash(_ context.Context, hash []byte) (*tari_generated.BlockHeaderResponse, error) {
	<-f.release
	return nil, errors.New("blockingTariRPC: released after the test observed the timeout")
}

func (f *blockingTariRPC) GetBlockByHeight(_ context.Context, heights []uint64) ([]*tari_generated.Block, error) {
	<-f.release
	return nil, errors.New("blockingTariRPC: released after the test observed the timeout")
}

// A stalled adapter must not hold up the rest of the unlocker pass.
func TestTariVerifier_CtxCancellationBoundsCallerWait(t *testing.T) {
	rpc := &blockingTariRPC{release: make(chan struct{})}
	defer close(rpc.release) // let the leaked goroutine finish so the test doesn't leave anything running after it returns
	v := newTariVerifierWithRPC(rpc)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := v.Verify(ctx, "aabbccdd", 100)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("Verify: expected an error when ctx is canceled while the underlying RPC is still blocked")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Verify: got error %v, want one wrapping context.DeadlineExceeded", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Verify: took %s to return after a 20ms ctx timeout against a permanently-blocked RPC -- ctx cancellation did not bound the caller's wait", elapsed)
	}
}

func TestTariVerifierRequiresConsistentEvidence(t *testing.T) {
	const hash = "01020304"
	good := &tari_generated.BlockHeaderResponse{Header: blockWithHash(hash, 8).Header}
	for _, tc := range []struct {
		name   string
		lookup *tari_generated.BlockHeaderResponse
		blocks []*tari_generated.Block
	}{
		{"nil lookup", nil, nil},
		{"missing header", &tari_generated.BlockHeaderResponse{}, nil},
		{"different lookup hash", &tari_generated.BlockHeaderResponse{Header: blockWithHash("05060708", 8).Header}, []*tari_generated.Block{blockWithHash(hash, 8)}},
		{"empty stream", good, nil},
		{"nil block", good, []*tari_generated.Block{nil}},
		{"missing canonical hash", good, []*tari_generated.Block{blockWithHash("", 8)}},
		{"wrong height", good, []*tari_generated.Block{blockWithHash("05060708", 9)}},
		{"ambiguous stream", good, []*tari_generated.Block{blockWithHash(hash, 8), blockWithHash("05060708", 8)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpc := &fakeTariRPC{header: tc.lookup, blocksByHt: map[uint64][]*tari_generated.Block{8: tc.blocks}}
			got, err := newTariVerifierWithRPC(rpc).Verify(context.Background(), hash, 8)
			if err == nil || got.Orphaned || got.Found {
				t.Fatalf("inconclusive reply resolved the block: %+v, err=%v", got, err)
			}
		})
	}
}

const auxHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func auxiliaryRPC() *fakeTariRPC {
	block := func() *tari_generated.Block {
		b := blockWithHash(auxHash, 900)
		b.Header.Pow = &tari_generated.ProofOfWork{PowAlgo: uint64(tari_generated.PowAlgo_POW_ALGOS_RANDOMXM)}
		return b
	}
	target := uint64(1234)
	return &fakeTariRPC{
		header: &tari_generated.BlockHeaderResponse{
			Header:        block().Header,
			Reward:        987654,
			Confirmations: 23,
			Difficulty:    9876, // achieved
		},
		diff: &tari_generated.NetworkDifficultyResponse{
			Height:             900,
			PowAlgo:            uint64(tari_generated.PowAlgo_POW_ALGOS_RANDOMXM),
			Difficulty:         617, // unadjusted
			AdjustedDifficulty: &target,
		},
		blocksByHt: map[uint64][]*tari_generated.Block{900: {block()}},
	}
}

func TestTariNativeLegProof(t *testing.T) {
	for _, tc := range []struct {
		algo string
		pow  tari_generated.PowAlgo_PowAlgos
	}{
		{"RXT", tari_generated.PowAlgo_POW_ALGOS_RANDOMXT},
		{"C29", tari_generated.PowAlgo_POW_ALGOS_CUCKAROO},
		{"SHA3X", tari_generated.PowAlgo_POW_ALGOS_SHA3X},
	} {
		t.Run(tc.algo, func(t *testing.T) {
			rpc := auxiliaryRPC()
			node := newTariVerifierWithRPC(rpc)
			leg, err := node.NativeLeg(tc.algo)
			if err != nil {
				t.Fatal(err)
			}
			submitted, canonical := rpc.header.Header, rpc.blocksByHt[900][0].Header
			valid := &tari_generated.ProofOfWork{PowAlgo: uint64(tc.pow)}
			submitted.Pow, canonical.Pow = valid, valid
			got, err := leg.Verify(t.Context(), auxHash, 900)
			if err != nil || !got.Found || got.Orphaned || got.ChainHeight != 900 || got.Reward != 987654 ||
				got.Confirmations != 23 || got.TargetDifficulty != 0 || rpc.diffHeight != 0 {
				t.Fatalf("native proof: %+v, err=%v, difficulty query=%d", got, err, rpc.diffHeight)
			}
			if _, err := leg.Verify(t.Context(), auxHash, 899); err == nil {
				t.Fatal("accepted a different submitted height")
			}
			if got, err := node.MergeMinedLeg().Verify(t.Context(), auxHash, 900); err == nil || got.Found {
				t.Fatalf("auxiliary verifier accepted native proof: %+v, err=%v", got, err)
			}
			for _, proof := range []*tari_generated.ProofOfWork{
				nil,
				{PowAlgo: uint64(tari_generated.PowAlgo_POW_ALGOS_RANDOMXM)},
				{PowAlgo: uint64(tari_generated.PowAlgo_POW_ALGOS_RANDOMXT)},
				{PowAlgo: uint64(tari_generated.PowAlgo_POW_ALGOS_CUCKAROO)},
				{PowAlgo: uint64(tari_generated.PowAlgo_POW_ALGOS_SHA3X)},
				{PowAlgo: 1<<32 + uint64(tc.pow)}, // truncating to the enum's int32 would match
			} {
				if proof.GetPowAlgo() == uint64(tc.pow) {
					continue
				}
				for _, h := range []*tari_generated.BlockHeader{submitted, canonical} {
					h.Pow = proof
					got, err := leg.Verify(t.Context(), auxHash, 900)
					if err == nil || got.Found || got.Reward != 0 {
						t.Fatalf("accepted submitted=%v canonical=%v: %+v, err=%v", submitted.Pow, canonical.Pow, got, err)
					}
					h.Pow = valid
				}
			}
			// A different block can win the height using a different algorithm.
			canonical.Hash[0] ^= 1
			canonical.Pow = &tari_generated.ProofOfWork{PowAlgo: randomXM}
			if got, err := leg.Verify(t.Context(), auxHash, 900); err != nil || !got.Found || !got.Orphaned || got.Reward != 0 {
				t.Fatalf("competing block: %+v, err=%v", got, err)
			}
		})
	}
}

func TestTariNativeLegRequiresKnownAlgorithm(t *testing.T) {
	node := newTariVerifierWithRPC(auxiliaryRPC())
	for _, algo := range []string{"", "RXM", "TARI", "unknown"} {
		if leg, err := node.NativeLeg(algo); err == nil || leg != nil {
			t.Errorf("unexpected native verifier for %q: %v, err=%v", algo, leg, err)
		}
	}
}

func TestMergeMinedLegResolvesTariHeightIndependently(t *testing.T) {
	for _, rxmHeight := range []int64{80, 900, 89000} {
		rpc := auxiliaryRPC()
		native := newTariVerifierWithRPC(rpc)
		got, err := native.MergeMinedLeg().Verify(t.Context(), strings.ToUpper(auxHash), rxmHeight)
		if err != nil || !got.Found || got.Orphaned || got.ChainHeight != 900 || got.CanonicalHash != auxHash ||
			got.TargetDifficulty != 1234 || got.Reward != 987654 || got.Confirmations != 23 || len(got.CanonicalOutputs) != 0 {
			t.Fatalf("RXM height %d: result = %+v, err = %v", rxmHeight, got, err)
		}
		if hex.EncodeToString(rpc.gotHash) != auxHash || rpc.diffHeight != 900 || len(rpc.gotHeights) != 1 || rpc.gotHeights[0] != 900 {
			t.Fatalf("RXM height %d: requested hash %x, diff %d, block %v", rxmHeight, rpc.gotHash, rpc.diffHeight, rpc.gotHeights)
		}
		// Building the auxiliary verifier cannot relax the native verifier
		// even when they share a connection and the hash is RandomXM.
		rpc.diffHeight = 0
		if _, err := native.Verify(t.Context(), auxHash, 899); err == nil {
			t.Fatal("native verifier accepted a different Tari height")
		}
		if got, err := native.Verify(t.Context(), auxHash, 900); err == nil || got.Found || rpc.diffHeight != 0 {
			t.Fatalf("native verifier accepted RandomXM at its true height: %+v, diff query height %d, err=%v", got, rpc.diffHeight, err)
		}
	}
}

func TestMergeMinedLegCanonicalOutputs(t *testing.T) {
	rpc := auxiliaryRPC()
	first, second := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	block := rpc.blocksByHt[900][0]
	coinbase := &tari_generated.OutputFeatures{OutputType: uint32(tari_generated.OutputType_COINBASE)}
	standard := &tari_generated.OutputFeatures{OutputType: uint32(tari_generated.OutputType_STANDARD)}
	block.Body = &tari_generated.AggregateBody{Outputs: []*tari_generated.TransactionOutput{
		nil, {}, {Commitment: first}, {Features: standard, Commitment: second},
		{Features: coinbase, Commitment: first}, {Features: coinbase, Commitment: first[:31]},
		{Features: coinbase, Commitment: make([]byte, 33)}, {Features: coinbase, Commitment: second},
	}}
	native := newTariVerifierWithRPC(rpc)
	aux := native.MergeMinedLeg()
	got, err := aux.Verify(t.Context(), auxHash, 500)
	if err != nil || len(got.CanonicalOutputs) != 2 || !bytes.Equal(got.CanonicalOutputs[0], first) || !bytes.Equal(got.CanonicalOutputs[1], second) {
		t.Fatalf("unexpected canonical commitments %x, err=%v", got.CanonicalOutputs, err)
	}
	first[0] = 3
	if got.CanonicalOutputs[0][0] != 1 {
		t.Fatal("result retained mutable RPC output")
	}
	// The winner at the same Tari height can use a different algorithm.
	block.Header.Hash = bytes.Repeat([]byte{4}, 32)
	block.Header.Pow.PowAlgo = uint64(tari_generated.PowAlgo_POW_ALGOS_SHA3X)
	got, err = aux.Verify(t.Context(), auxHash, 500)
	if err != nil || !got.Found || !got.Orphaned || got.ChainHeight != 900 || got.CanonicalHash != hex.EncodeToString(block.Header.Hash) ||
		got.Reward != 0 || got.TargetDifficulty != 0 || len(got.CanonicalOutputs) != 0 {
		t.Fatalf("unexpected orphan evidence %+v, err=%v", got, err)
	}

	rpc.header.Header = block.Header
	sha3x, err := native.NativeLeg("SHA3X")
	if err != nil {
		t.Fatal(err)
	}
	got, err = sha3x.Verify(t.Context(), hex.EncodeToString(block.Header.Hash), 900)
	if err != nil || !got.Found || got.Orphaned || len(got.CanonicalOutputs) != 0 {
		t.Fatalf("unexpected native result: %+v, err=%v", got, err)
	}
}

func TestMergeMinedLegUnknownHashDoesNotCompareTips(t *testing.T) {
	rpc := &fakeTariRPC{headerErr: status.Error(codes.NotFound, "not known")}
	aux := newTariVerifierWithRPC(rpc).MergeMinedLeg()
	got, err := aux.Verify(t.Context(), auxHash, 1)
	if err != nil || got.Found || got.NodeBehind || got.ChainHeight != 0 || rpc.askedTip || rpc.diffHeight != 0 || len(rpc.gotHeights) != 0 {
		t.Fatalf("missing header produced evidence %+v, err=%v, rpc=%+v", got, err, rpc)
	}
	rpc.headerErr = status.Error(codes.Unavailable, "offline")
	if _, err := aux.Verify(t.Context(), auxHash, 1); err == nil {
		t.Fatal("node failure treated as an unknown hash")
	}
}

func TestMergeMinedLegRejectsInvalidEvidence(t *testing.T) {
	otherAlgo := uint64(tari_generated.PowAlgo_POW_ALGOS_RANDOMXT)
	for _, tc := range []struct {
		name   string
		mutate func(*fakeTariRPC)
	}{
		{"nil response", func(r *fakeTariRPC) { r.header = nil }},
		{"missing header", func(r *fakeTariRPC) { r.header.Header = nil }},
		{"different hash", func(r *fakeTariRPC) { r.header.Header.Hash[0]++ }},
		{"missing proof", func(r *fakeTariRPC) { r.header.Header.Pow = nil }},
		{"wrong proof", func(r *fakeTariRPC) { r.header.Header.Pow.PowAlgo = otherAlgo }},
		{"zero height", func(r *fakeTariRPC) { r.header.Header.Height = 0 }},
		{"height overflow", func(r *fakeTariRPC) { r.header.Header.Height = math.MaxInt64 + 1 }},
		{"zero reward", func(r *fakeTariRPC) { r.header.Reward = 0 }},
		{"reward overflow", func(r *fakeTariRPC) { r.header.Reward = math.MaxInt64 + 1 }},
		{"depth overflow", func(r *fakeTariRPC) { r.header.Confirmations = math.MaxInt64 + 1 }},
		{"canonical RPC failed", func(r *fakeTariRPC) { r.blocksErr = errors.New("offline") }},
		{"no canonical block", func(r *fakeTariRPC) { r.blocksByHt = nil }},
		{"nil canonical block", func(r *fakeTariRPC) { r.blocksByHt[900][0] = nil }},
		{"duplicate canonical block", func(r *fakeTariRPC) { r.blocksByHt[900] = append(r.blocksByHt[900], r.blocksByHt[900][0]) }},
		{"different canonical height", func(r *fakeTariRPC) { r.blocksByHt[900][0].Header.Height = 500 }},
		{"truncated canonical hash", func(r *fakeTariRPC) { r.blocksByHt[900][0].Header.Hash = []byte{1} }},
		{"missing canonical proof", func(r *fakeTariRPC) { r.blocksByHt[900][0].Header.Pow = nil }},
		{"conflicting canonical proof", func(r *fakeTariRPC) { r.blocksByHt[900][0].Header.Pow.PowAlgo = otherAlgo }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpc := auxiliaryRPC()
			tc.mutate(rpc)
			got, err := newTariVerifierWithRPC(rpc).MergeMinedLeg().Verify(t.Context(), auxHash, 500)
			if err == nil || got.Found || got.Orphaned || got.Reward != 0 || got.TargetDifficulty != 0 {
				t.Fatalf("inconsistent response resolved block %+v, err=%v", got, err)
			}
		})
	}
}

func TestMergeMinedLegRejectsInvalidSubmission(t *testing.T) {
	for _, tc := range []struct {
		hash   string
		height int64
	}{
		{auxHash, 0}, {auxHash, -1}, {auxHash[:62], 1}, {auxHash + "ff", 1}, {strings.Repeat("z", 64), 1},
	} {
		rpc := auxiliaryRPC()
		_, err := newTariVerifierWithRPC(rpc).MergeMinedLeg().Verify(t.Context(), tc.hash, tc.height)
		if err == nil || rpc.gotHash != nil {
			t.Fatalf("invalid submission %+v reached node or succeeded, err=%v", tc, err)
		}
	}
}

func TestMergeMinedLegUnavailableTargetStillVerifiesBlock(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*fakeTariRPC)
	}{
		{"RPC unavailable", func(r *fakeTariRPC) { r.diffErr = status.Error(codes.Unavailable, "offline") }},
		{"nil response", func(r *fakeTariRPC) { r.diff = nil }},
		{"wrong height", func(r *fakeTariRPC) { r.diff.Height = 500 }},
		{"wrong algorithm", func(r *fakeTariRPC) { r.diff.PowAlgo = uint64(tari_generated.PowAlgo_POW_ALGOS_RANDOMXT) }},
		{"legacy node", func(r *fakeTariRPC) { r.diff.AdjustedDifficulty = nil }},
		{"zero", func(r *fakeTariRPC) { *r.diff.AdjustedDifficulty = 0 }},
		{"overflow", func(r *fakeTariRPC) { *r.diff.AdjustedDifficulty = math.MaxInt64 + 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpc := auxiliaryRPC()
			tc.mutate(rpc)
			got, err := newTariVerifierWithRPC(rpc).MergeMinedLeg().Verify(t.Context(), auxHash, 500)
			if err != nil || !got.Found || got.Orphaned || got.TargetDifficulty != 0 || got.Reward != 987654 || got.ChainHeight != 900 {
				t.Fatalf("expected canonical block with no verified target, got %+v, err=%v", got, err)
			}
		})
	}
}

// Caller cancellation must abort verification even if an injected
// difficulty adapter fails to honor cancellation.
type blockingDifficultyRPC struct {
	*fakeTariRPC
	started, release chan struct{}
}

func (r *blockingDifficultyRPC) GetNetworkDiff(context.Context, uint64) (*tari_generated.NetworkDifficultyResponse, error) {
	close(r.started)
	<-r.release
	return r.diff, nil
}

func TestMergeMinedLegCancellationDuringDifficulty(t *testing.T) {
	rpc := &blockingDifficultyRPC{auxiliaryRPC(), make(chan struct{}), make(chan struct{})}
	defer close(rpc.release)
	aux := newTariVerifierWithRPC(rpc).MergeMinedLeg()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := aux.Verify(ctx, auxHash, 500)
		done <- err
	}()
	select {
	case <-rpc.started:
		cancel()
	case err := <-done:
		t.Fatalf("verification returned before difficulty lookup: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("difficulty lookup never started")
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || len(rpc.gotHeights) != 0 {
			t.Fatalf("verification continued after cancellation: heights=%v, err=%v", rpc.gotHeights, err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("caller remained blocked after cancellation")
	}
}
