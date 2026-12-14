// Copyright and license: see repository LICENSE (MIT).
package jobs

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"golang.org/x/crypto/sha3"

	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

func TestRestampSharesNonceHistoryOnlyForTheSameWork(t *testing.T) {
	jm := NewJobManager(JobManagerConfig{Node: &fakeNodeClient{height: 10}, StaticDifficulty: 20})
	ctx := context.Background()
	first, err := jm.JobForSession(ctx, "first")
	if err != nil {
		t.Fatal(err)
	}
	if !first.MarkNonceUsed(8) {
		t.Fatal("initial nonce was rejected")
	}
	updated, err := jm.RestampDifficulty(ctx, "first", 40)
	if err != nil {
		t.Fatal(err)
	}
	if id, diff := updated.DeliveryKey(); id != first.ID || diff != 40 || updated.IssuedAt() != first.CreatedAt || first.StaticDifficulty != 20 {
		t.Fatal("difficulty change must preserve identity and issue time without modifying the previous job")
	}
	if updated.MarkNonceUsed(8) || !updated.MarkNonceUsed(9) || first.MarkNonceUsed(9) {
		t.Fatal("old and new difficulty must share a nonce history")
	}
	independent, err := jm.JobForSession(ctx, "second")
	if err != nil {
		t.Fatal(err)
	}
	if !independent.MarkNonceUsed(8) {
		t.Fatal("different session lost its own nonce space")
	}
	jm.InvalidateAll(TemplateSourceLocal)
	fresh, err := jm.RestampDifficulty(ctx, "first", 50)
	if err != nil {
		t.Fatal(err)
	}
	if fresh.ID == first.ID || !fresh.MarkNonceUsed(8) {
		t.Fatal("new work inherited a stale job identity")
	}
}

func TestRestampBeforeFirstShare(t *testing.T) {
	jm := NewJobManager(JobManagerConfig{Node: &fakeNodeClient{}, StaticDifficulty: 20})
	first, err := jm.JobForSession(t.Context(), "miner")
	if err != nil {
		t.Fatal(err)
	}
	updated, err := jm.RestampDifficulty(t.Context(), "miner", 50)
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan bool, 2)
	for _, job := range []*Job{first, updated} {
		go func() { accepted <- job.MarkNonceUsed(119) }()
	}
	if <-accepted == <-accepted {
		t.Fatal("exactly one concurrent submit must record the nonce")
	}
}

func TestSessionWorkDistinctAcrossGenerations(t *testing.T) {
	jm, _ := newExtraNonceFixtureJobManager(t, 3_600_000)
	const n = 48
	for round := 0; round < 3; round++ {
		var wg sync.WaitGroup
		results := make([]*Job, n)
		for i := range results {
			wg.Go(func() {
				job, err := jm.JobForSession(t.Context(), fmt.Sprintf("miner-%d", i))
				if err != nil {
					t.Errorf("get work: %v", err)
					return
				}
				results[i] = job
			})
		}
		wg.Wait()
		seen := map[string]bool{}
		for _, job := range results {
			if job == nil || len(job.Header) == 0 || seen[string(job.Header)] {
				t.Fatalf("missing or repeated work in generation %d", round)
			}
			seen[string(job.Header)] = true
		}
		jm.InvalidateAll(TemplateSourceLocal)
	}
}

// Interleave a real invalidation with template acquisition without sleeping
// or adding test hooks to the production cache.
type changingTipNode struct {
	*fakeNodeClient
	afterFetch func(*Job)
}

func (n *changingTipNode) GetBlockTemplate(ctx context.Context, addr string, a poolpb.Algo) (*Job, error) {
	job, err := n.fakeNodeClient.GetBlockTemplate(ctx, addr, a)
	if err == nil {
		n.afterFetch(job)
	}
	return job, err
}

func TestInFlightFetchCannotRepopulateInvalidatedCaches(t *testing.T) {
	for _, algo := range []poolpb.Algo{poolpb.Algo_ALGO_SHA3X, poolpb.Algo_ALGO_RXM} {
		t.Run(algo.String(), func(t *testing.T) {
			node := &changingTipNode{fakeNodeClient: &fakeNodeClient{height: 11}}
			jm := NewJobManager(JobManagerConfig{Node: node, Algo: algo})
			var staleID string
			node.afterFetch = func(job *Job) {
				if job.Height != 11 {
					return
				}
				staleID = job.ID
				node.setHeight(12)
				jm.InvalidateAll(TemplateSourceLocal)
			}
			got, err := jm.JobForSession(t.Context(), "miner")
			if err != nil {
				t.Fatal(err)
			}
			if got.Height != 12 || node.templateCalls.Load() != 2 {
				t.Fatalf("height=%d fetches=%d", got.Height, node.templateCalls.Load())
			}
			if _, found := jm.GetJob(staleID); found {
				t.Fatal("stale job ID is still cached")
			}
			if ns, ni := jm.CacheSizes(); ns != 1 || ni != 1 {
				t.Fatalf("unexpected cache sizes %d, %d", ns, ni)
			}
		})
	}
}

func TestSharedFetchCannotReplaceNewRelayGeneration(t *testing.T) {
	node := &changingTipNode{fakeNodeClient: &fakeNodeClient{height: 11}}
	jm := NewJobManager(JobManagerConfig{Node: node, Algo: poolpb.Algo_ALGO_RXM})
	node.afterFetch = func(job *Job) {
		seed, _ := validStampableMoneroTemplateJob(t)
		jm.adoptRelayedJob(seed)
	}
	got, err := jm.JobForSession(t.Context(), "miner")
	if err != nil {
		t.Fatal(err)
	}
	if got.Height != 9_999_999 || node.templateCalls.Load() != 1 {
		t.Fatalf("height=%d fetches=%d", got.Height, node.templateCalls.Load())
	}
}

func TestGenerationRetryHonorsCancellation(t *testing.T) {
	for _, algo := range []poolpb.Algo{poolpb.Algo_ALGO_SHA3X, poolpb.Algo_ALGO_RXM} {
		t.Run(algo.String(), func(t *testing.T) {
			node := &changingTipNode{fakeNodeClient: &fakeNodeClient{height: 11}}
			jm := NewJobManager(JobManagerConfig{Node: node, Algo: algo})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			node.afterFetch = func(*Job) {
				jm.InvalidateAll(TemplateSourceLocal)
				cancel()
			}
			if _, err := jm.JobForSession(ctx, "miner"); !errors.Is(err, context.Canceled) {
				t.Fatalf("expected cancellation, got %v", err)
			}
			if node.templateCalls.Load() != 1 {
				t.Fatal("canceled template fetch retried")
			}
		})
	}
}

func TestGenerationRetryIsBounded(t *testing.T) {
	for _, algo := range []poolpb.Algo{poolpb.Algo_ALGO_SHA3X, poolpb.Algo_ALGO_RXM} {
		t.Run(algo.String(), func(t *testing.T) {
			node := &changingTipNode{fakeNodeClient: &fakeNodeClient{height: 11}}
			jm := NewJobManager(JobManagerConfig{Node: node, Algo: algo})
			node.afterFetch = func(*Job) {
				if node.templateCalls.Load() > maxGenerationAttempts {
					t.Fatal("template fetch exceeded its retry limit")
				}
				jm.InvalidateAll(TemplateSourceLocal)
			}
			if job, err := jm.JobForSession(t.Context(), "miner"); err == nil || job != nil {
				t.Fatalf("expected an error and no job, got job %v, err %v", job, err)
			}
			if n := node.templateCalls.Load(); n != maxGenerationAttempts {
				t.Fatalf("expected %d attempts, got %d", maxGenerationAttempts, n)
			}
			if ns, ni := jm.CacheSizes(); ns != 0 || ni != 0 {
				t.Fatalf("stale work remains in the cache, sessions %d, IDs %d", ns, ni)
			}
		})
	}
}

func TestMoneroCandidateMatchesValidatedBlobAndBlockID(t *testing.T) {
	const nonce = 0x03020100
	for _, useXNP := range []bool{false, true} {
		t.Run(fmt.Sprintf("xnp=%t", useXNP), func(t *testing.T) {
			job, _ := validStampableMoneroTemplateJob(t)
			original := bytes.Clone(job.RawTemplateBlob)
			proof := SubmitProof{ResultHex: strings.Repeat("12", 32)}
			var want []byte
			var err error
			if useXNP {
				worker, pool := uint32(0), uint32(0x12345678)
				proof.WorkerNonce, proof.PoolNonce = &worker, &pool
				want, err = MoneroHashingBlobForXNPSubmit(job, nonce, worker, pool)
			} else {
				want, err = MoneroHashingBlobForSubmit(job, nonce)
			}
			if err != nil {
				t.Fatal(err)
			}
			_, candidate, err := (&MoneroNodeClient{}).BuildCandidateBlock(job, nonce, proof)
			if err != nil {
				t.Fatal(err)
			}
			block := candidate.(*MoneroCandidate)
			got, err := convertRawTemplateBlobToHashingBlob(hex.EncodeToString(block.TemplateBlob))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) || !bytes.Equal(job.RawTemplateBlob, original) {
				t.Fatal("candidate differs from validated work or modifies the template")
			}
			// Monero includes the serialized byte length before the hashing blob.
			h := sha3.NewLegacyKeccak256()
			h.Write(binary.AppendUvarint(nil, uint64(len(want))))
			h.Write(want)
			wantID := hex.EncodeToString(h.Sum(nil))
			id, err := ComputeMoneroBlockID(block)
			if err != nil || id != wantID {
				t.Fatalf("candidate ID = %s, %v, want %s", id, err, wantID)
			}
		})
	}
}

func TestInvalidMoneroCandidate(t *testing.T) {
	for _, block := range []*MoneroCandidate{nil, {}, {TemplateBlob: []byte{1, 1}}} {
		if id, err := ComputeMoneroBlockID(block); id != "" || err == nil {
			t.Fatalf("invalid candidate produced %q, %v", id, err)
		}
	}
	job, _ := validStampableMoneroTemplateJob(t)
	data := job.TemplateData.(*MoneroTemplateData)
	data.ReservedOffset = len(data.TemplateBlob) - 15
	var zero uint32
	if _, _, err := (&MoneroNodeClient{}).BuildCandidateBlock(job, 0, SubmitProof{WorkerNonce: &zero, PoolNonce: &zero, ResultHex: strings.Repeat("01", 32)}); err == nil {
		t.Fatal("candidate accepted an incomplete XNP reservation")
	}
}
