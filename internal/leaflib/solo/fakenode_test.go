// Copyright and license: see repository LICENSE (MIT).
package solo

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/protobuf/proto"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/jobs"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

// fakeNodeClient uses the shared Tari template and candidate builders without RPC.
type fakeNodeClient struct {
	mu sync.Mutex

	height           uint64
	targetDifficulty uint64
	mergeMiningHash  []byte

	blockHashSeed []byte

	vmKey []byte

	powData []byte

	templateCalls atomic.Int64
	tipCalls      atomic.Int64
	submitCalls   atomic.Int64

	getBlockTemplateErr error
	getTipInfoErr       error
	submitBlockErr      error

	lastSubmittedBlock *tari_generated.Block
	lastRequestedAlgo  poolpb.Algo
}

func (f *fakeNodeClient) GetBlockTemplate(_ context.Context, payoutAddress string, algo poolpb.Algo) (*Job, error) {
	call := f.templateCalls.Add(1)
	if f.getBlockTemplateErr != nil {
		return nil, f.getBlockTemplateErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastRequestedAlgo = algo
	blockHash := f.syntheticBlockHash(call)
	result := &tari_generated.GetNewBlockResult{
		BlockHash:       blockHash,
		MergeMiningHash: f.mergeMiningHash,
		VmKey:           f.vmKey,
		Block: &tari_generated.Block{
			Header: &tari_generated.BlockHeader{
				Height: f.height,
				Pow:    &tari_generated.ProofOfWork{PowData: f.powData},
			},
		},
		MinerData: &tari_generated.MinerData{
			TargetDifficulty: f.targetDifficulty,
		},
	}
	return jobs.TariJobFromResult(result, algo)
}

func (f *fakeNodeClient) syntheticBlockHash(call int64) []byte {
	seed := f.blockHashSeed
	if len(seed) == 0 {
		seed = []byte("default-test-block-hash-32byte!")
	}
	hash := make([]byte, len(seed))
	copy(hash, seed)
	if len(hash) < 8 {
		padded := make([]byte, 8)
		copy(padded, hash)
		hash = padded
	}
	binary.BigEndian.PutUint64(hash[:8], uint64(call))
	return hash
}

func (f *fakeNodeClient) GetTipInfo(_ context.Context) (uint64, error) {
	f.tipCalls.Add(1)
	if f.getTipInfoErr != nil {
		return 0, f.getTipInfoErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.height, nil
}

func (f *fakeNodeClient) BuildCandidateBlock(job *Job, nonce uint64, proof SubmitProof) (uint64, any, error) {
	return jobs.BuildTariCandidateBlock(job, nonce, proof)
}

func (f *fakeNodeClient) SubmitBlock(_ context.Context, candidate any) error {
	f.submitCalls.Add(1)
	block, ok := candidate.(*tari_generated.Block)
	if !ok {
		return errors.New("fakeNodeClient.SubmitBlock: candidate is not a *tari_generated.Block")
	}
	f.mu.Lock()
	f.lastSubmittedBlock = block
	f.mu.Unlock()
	if f.submitBlockErr != nil {
		return f.submitBlockErr
	}
	return nil
}

func (f *fakeNodeClient) setHeight(h uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.height = h
}

func (f *fakeNodeClient) TemplateBytesForRelay(job *Job) ([]byte, error) {
	if job == nil {
		return nil, nil
	}
	result, ok := job.TemplateData.(*tari_generated.GetNewBlockResult)
	if !ok || result == nil {
		return nil, nil
	}
	return proto.Marshal(result)
}

func (f *fakeNodeClient) JobFromTemplateBytes(data []byte, algo poolpb.Algo) (*Job, error) {
	var result tari_generated.GetNewBlockResult
	if err := proto.Unmarshal(data, &result); err != nil {
		return nil, fmt.Errorf("fakeNodeClient: JobFromTemplateBytes: unmarshal: %w", err)
	}
	return jobs.TariJobFromResult(&result, algo)
}
