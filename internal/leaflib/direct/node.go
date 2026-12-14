// Copyright and license: see repository LICENSE (MIT).
package direct

import (
	"context"
	"fmt"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	tarilib "github.com/Jagtech-Services/go-tari-lib/v3/nodeGRPC"
	"google.golang.org/protobuf/proto"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/jobs"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

// NodeClient is leaf-direct's own implementation of jobs.NodeClient
// (the coin-agnostic interface — see internal/leaflib/jobs/node.go's
// own doc comment), backed by github.com/Jagtech-Services/go-tari-lib/v3's real
// per-call-injectable *nodeGRPC.Client (v1.2.0), NOT
// go-tari-grpc-lib/v3's older package-level-singleton-only API that
// jobs.GRPCNodeClient wraps. leaf-direct's primary template-fetch
// connection uses this same safe, independently-connected Client type
// as the multi-node block submitter (multisubmit.go) — there is no
// reason for the primary connection to use the unsafe singleton API
// just because leaf-solo historically did.
type NodeClient struct {
	client *tarilib.Client

	// coinbaseExtraTag is this instance's configured coinbase-extra
	// ownership tag, leaf-direct's own counterpart to
	// jobs/node.go's GRPCNodeClient.coinbaseExtraTag — see that
	// field's doc comment. Runtime-configurable (was formerly a
	// single hardcoded package-level "GCPOOL-DIRECT" constant) —
	// see cmd/leaf-direct/main.go's -coinbase-extra-tag flag.
	coinbaseExtraTag []byte
}

// NewNodeClient dials address (host:port) via tarilib.NewClient and
// returns a ready-to-use NodeClient. Unlike jobs.NewGRPCNodeClient,
// this holds its own independent connection — constructing more than
// one of these (e.g. for template source + a distinct GRPC relay
// consumer node) is fully safe, unlike the singleton API leaf-solo
// uses. coinbaseExtraTag is already-normalized (see
// jobs.NormalizeCoinbaseExtraTag) and is appended to every fetched
// block template's coinbase-extra field ahead of the per-xn random
// nonce (see GetBlockTemplate).
func NewNodeClient(address string, coinbaseExtraTag []byte) (*NodeClient, error) {
	c, err := tarilib.NewClient(address)
	if err != nil {
		return nil, err
	}
	return &NodeClient{client: c, coinbaseExtraTag: coinbaseExtraTag}, nil
}

// tariPowAlgo mirrors jobs/node.go's own unexported tariPowAlgo exactly
// (same real tari_generated.PowAlgo_PowAlgos mapping — see that
// function's doc comment for the full provenance) — duplicated here
// rather than imported because it is unexported in the read-only solo
// package.
func tariPowAlgo(algo poolpb.Algo) tari_generated.PowAlgo_PowAlgos {
	switch algo {
	case poolpb.Algo_ALGO_C29:
		return tari_generated.PowAlgo_POW_ALGOS_CUCKAROO
	case poolpb.Algo_ALGO_RXT:
		return tari_generated.PowAlgo_POW_ALGOS_RANDOMXT
	default:
		return tari_generated.PowAlgo_POW_ALGOS_SHA3X
	}
}

// GetBlockTemplate implements jobs.NodeClient. Mirrors
// jobs.GRPCNodeClient.GetBlockTemplate's real coinbase-extra
// randomization exactly (see that method's doc comment for the full
// per-xn rationale) — duplicated rather than reused because
// jobs.GRPCNodeClient is a concrete type bound to the singleton API,
// not something this type can delegate to while using its own
// independent connection. Builds a fully-formed *jobs.Job directly
// (per the coin-agnostic NodeClient contract — see jobs/node.go's doc
// comment), not a coin-typed result JobManager would need to parse
// itself.
func (c *NodeClient) GetBlockTemplate(_ context.Context, payoutAddress string, algo poolpb.Algo) (*jobs.Job, error) {
	coinbaseExtra := c.buildCoinbaseExtra()

	coinbases := []*tari_generated.NewBlockCoinbase{
		{
			Address:            payoutAddress,
			Value:              100,
			StealthPayment:     false,
			RevealedValueProof: true,
			CoinbaseExtra:      coinbaseExtra,
		},
	}

	result, err := c.client.GetNewBlockTemplateWithCoinbases(&tari_generated.GetNewBlockTemplateWithCoinbasesRequest{
		Algo:      &tari_generated.PowAlgo{PowAlgo: tariPowAlgo(algo)},
		Coinbases: coinbases,
	})
	if err != nil {
		return nil, err
	}
	return tariJobFromResult(result, algo)
}

// buildCoinbaseExtra combines this instance's configured
// coinbaseExtraTag with a fresh per-xn random nonce buffer into the
// exact []byte GetBlockTemplate submits as CoinbaseExtra — leaf-direct's
// own counterpart to jobs.GRPCNodeClient.buildCoinbaseExtra. Factored
// out so tests can exercise the exact tag-inclusion logic without a
// real GRPC connection (see node_test.go).
func (c *NodeClient) buildCoinbaseExtra() []byte {
	nonceBuf := leaflib.RandomNonceBuf()
	coinbaseExtra := make([]byte, 0, len(c.coinbaseExtraTag)+len(nonceBuf))
	coinbaseExtra = append(coinbaseExtra, c.coinbaseExtraTag...)
	coinbaseExtra = append(coinbaseExtra, nonceBuf...)
	return coinbaseExtra
}

// Keep the direct adapter and its session harness on the same template builder.
func tariJobFromResult(result *tari_generated.GetNewBlockResult, algo poolpb.Algo) (*jobs.Job, error) {
	return jobs.TariJobFromResult(result, algo)
}

// GetTipInfo implements jobs.NodeClient.
func (c *NodeClient) GetTipInfo(_ context.Context) (uint64, error) {
	tip, err := c.client.GetTipInfo()
	if err != nil {
		return 0, err
	}
	return tip.GetMetadata().GetBestBlockHeight(), nil
}

// BuildCandidateBlock shares Tari candidate construction with solo.
func (c *NodeClient) BuildCandidateBlock(job *jobs.Job, nonce uint64, proof jobs.SubmitProof) (uint64, any, error) {
	return tariBuildCandidateBlock(job, nonce, proof)
}

func tariBuildCandidateBlock(job *jobs.Job, nonce uint64, proof jobs.SubmitProof) (uint64, any, error) {
	return jobs.BuildTariCandidateBlock(job, nonce, proof)
}

// SubmitBlock implements jobs.NodeClient. candidate must be a
// *tari_generated.Block produced by this SAME implementation's own
// BuildCandidateBlock. This is leaf-direct's PRIMARY node's submission
// path — used only as a fallback/legacy single-node path (e.g.
// Probe-adjacent code, or if no LEAF_DIRECT_SUBMIT_NODES are configured
// at all beyond the primary). The real, primary block-submission path
// for a genuine find is MultiNodeSubmitter.SubmitBlock (multisubmit.go),
// which always includes the primary node's own address alongside any
// additionally configured ones — see cmd/leaf-direct/main.go's wiring.
func (c *NodeClient) SubmitBlock(_ context.Context, candidate any) error {
	block, ok := candidate.(*tari_generated.Block)
	if !ok {
		return fmt.Errorf("direct: SubmitBlock: candidate is not a *tari_generated.Block (got %T)", candidate)
	}
	_, err := c.client.SubmitBlock(block)
	return err
}

// TemplateBytesForRelay implements jobs.NodeClient — the real,
// production implementation for leaf-direct's relay-template-adoption
// feature (see this feature's own brief: leaf-direct is the ONLY
// NodeClient implementation this is wired for; every leaf-direct
// instance of a given pool/algo shares the SAME fleet-wide
// payout_address, so a sibling's relayed template already pays the
// correct destination -- no coinbase-mismatch concern to design
// around here, unlike leaf-solo's per-operator addresses).
//
// job.TemplateData already holds the real, complete
// *tari_generated.GetNewBlockResult this job was built from (see
// tariJobFromResult below) -- proto.Marshal of that exact value is
// the complete real upstream payload (Block/Header/Pow chain and
// all), genuinely sufficient for JobFromTemplateBytes (on ANY
// receiving leaf-direct instance, since they all run this SAME code)
// to reconstruct an equivalent *jobs.Job from scratch via the SAME
// tariJobFromResult helper GetBlockTemplate itself uses -- so job
// construction logic is never duplicated between the local-fetch and
// relay-adopt paths.
//
// Returns (nil, nil) -- never an error -- if job.TemplateData does
// not hold the expected real Tari type (e.g. a nil/zero-value Job, or
// one from some other coin's NodeClient): this must never be treated
// as a reason to fail the primary tip-poll/publish path (see
// jobs.NodeClient.TemplateBytesForRelay's own interface doc comment).
func (c *NodeClient) TemplateBytesForRelay(job *jobs.Job) ([]byte, error) {
	if job == nil {
		return nil, nil
	}
	result, ok := job.TemplateData.(*tari_generated.GetNewBlockResult)
	if !ok || result == nil {
		return nil, nil
	}
	data, err := proto.Marshal(result)
	if err != nil {
		return nil, fmt.Errorf("direct: TemplateBytesForRelay: marshaling GetNewBlockResult: %w", err)
	}
	return data, nil
}

// JobFromTemplateBytes implements jobs.NodeClient — the real,
// production counterpart to TemplateBytesForRelay above: unmarshal
// data back into a *tari_generated.GetNewBlockResult and hand it to
// the EXACT SAME tariJobFromResult helper GetBlockTemplate itself
// calls, so a relay-adopted job is built via identical logic to a
// locally-fetched one, never a shadow reimplementation.
func (c *NodeClient) JobFromTemplateBytes(data []byte, algo poolpb.Algo) (*jobs.Job, error) {
	var result tari_generated.GetNewBlockResult
	if err := proto.Unmarshal(data, &result); err != nil {
		return nil, fmt.Errorf("direct: JobFromTemplateBytes: unmarshaling GetNewBlockResult: %w", err)
	}
	return tariJobFromResult(&result, algo)
}

// Close releases the underlying GRPC connection.
func (c *NodeClient) Close() error {
	return c.client.Close()
}

// Compile-time assertion that NodeClient satisfies jobs.NodeClient
// (the coin-agnostic interface this package's own NodeClient
// implementation must match).
var _ jobs.NodeClient = (*NodeClient)(nil)
