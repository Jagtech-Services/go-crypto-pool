// Copyright and license: see repository LICENSE (MIT).
package chain

import (
	"context"
	"encoding/hex"
	"errors"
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
	gotHash    []byte
	gotHeights []uint64
}

func (f *fakeTariRPC) GetTipInfo(context.Context) (*tari_generated.TipInfoResponse, error) {
	return f.tip, f.tipErr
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

// blockingTariRPC is a tariNodeRPC whose GetHeaderByHash blocks until
// release is closed, IGNORING the ctx it's given -- simulating a
// hung base node/underlying transport that (for whatever reason)
// doesn't honor ctx cancellation as promptly as expected, exercising
// callWithContext's belt-and-braces caller-side race (see that
// function's and Verify's own doc comments for why this defensive
// layer is kept even though the real go-tari-grpc-lib/v3 nodeGRPC
// package DOES accept and honor ctx as of v3.3.0).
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

// TestTariVerifier_CtxCancellationBoundsCallerWait is the regression
// test for PROD_HARDENING_REVIEW.md finding #20's TariVerifier.Verify
// item: a canceled/timed-out ctx must unblock Verify's CALLER
// promptly, even if the underlying RPC call it raced against ignores
// that same ctx and keeps running in the background (see
// callWithContext's own doc comment for why this defensive race is
// kept even now that the real nodeGRPC package itself accepts ctx).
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
