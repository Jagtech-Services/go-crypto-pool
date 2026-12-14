// Copyright and license: see repository LICENSE (MIT).
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/chain"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/wallet"
	tari "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Each invocation gets its own loopback services. Keep callers sequential
// because the node SDK shares one connection across the whole process.
func auxiliaryTestRPCs(t *testing.T, height, reward, difficulty uint64) (nodeAddr, walletAddr, hash string) {
	t.Helper()
	digest := sha256.Sum256([]byte(fmt.Sprintf("%s/%d/%d/%d", t.Name(), height, reward, difficulty)))
	commitment := sha256.Sum256(digest[:])
	block := &tari.Block{
		Header: &tari.BlockHeader{
			Hash:   digest[:],
			Height: height,
			Pow:    &tari.ProofOfWork{PowAlgo: uint64(tari.PowAlgo_POW_ALGOS_RANDOMXM)},
		},
		Body: &tari.AggregateBody{Outputs: []*tari.TransactionOutput{{Commitment: commitment[:]}}},
	}
	node := grpc.NewServer()
	tari.RegisterBaseNodeServer(node, &auxiliaryNodeServer{block: block, reward: reward, difficulty: difficulty})
	w := grpc.NewServer()
	tari.RegisterWalletServer(w, &auxiliaryWalletServer{receipt: &tari.TransactionInfo{
		Status:             tari.TransactionStatus_TRANSACTION_STATUS_COINBASE_CONFIRMED,
		Direction:          tari.TransactionDirection_TRANSACTION_DIRECTION_INBOUND,
		MinedInBlockHeight: height,
		Amount:             reward,
		OutputCommitments:  [][]byte{commitment[:]},
	}})
	return serveAuxiliaryRPC(t, node), serveAuxiliaryRPC(t, w), hex.EncodeToString(digest[:])
}

func serveAuxiliaryRPC(t *testing.T, server *grpc.Server) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-done; err != nil && err != grpc.ErrServerStopped {
			t.Errorf("serving test RPC: %v", err)
		}
	})
	return listener.Addr().String()
}

type auxiliaryNodeServer struct {
	tari.UnimplementedBaseNodeServer
	block              *tari.Block
	reward, difficulty uint64
}

func (s *auxiliaryNodeServer) GetHeaderByHash(_ context.Context, req *tari.GetHeaderByHashRequest) (*tari.BlockHeaderResponse, error) {
	if !bytes.Equal(req.GetHash(), s.block.Header.Hash) {
		return nil, status.Error(codes.NotFound, "unknown block hash")
	}
	return &tari.BlockHeaderResponse{
		Header: s.block.Header, Reward: s.reward, Confirmations: 120,
		Difficulty: s.difficulty + 1, // achieved work differs from the historical target
	}, nil
}

func (s *auxiliaryNodeServer) GetBlocks(req *tari.GetBlocksRequest, stream grpc.ServerStreamingServer[tari.HistoricalBlock]) error {
	if len(req.GetHeights()) != 1 || req.GetHeights()[0] != s.block.Header.Height {
		return status.Error(codes.InvalidArgument, "expected one canonical Tari height")
	}
	return stream.Send(&tari.HistoricalBlock{Block: s.block, Confirmations: 121})
}

func (s *auxiliaryNodeServer) GetNetworkDifficulty(req *tari.HeightRequest, stream grpc.ServerStreamingServer[tari.NetworkDifficultyResponse]) error {
	height := s.block.Header.Height
	if req.GetStartHeight() != height || req.GetEndHeight() != height || req.GetFromTip() != 0 {
		return status.Error(codes.InvalidArgument, "expected difficulty for the exact Tari height")
	}
	return stream.Send(&tari.NetworkDifficultyResponse{
		Height: height, PowAlgo: s.block.Header.Pow.PowAlgo,
		Difficulty: s.difficulty / 2, AdjustedDifficulty: &s.difficulty,
	})
}

// Only the read-only receipt RPC is implemented. The generated server
// rejects transfers and all other wallet operations.
type auxiliaryWalletServer struct {
	tari.UnimplementedWalletServer
	receipt *tari.TransactionInfo
}

func (s *auxiliaryWalletServer) GetBlockHeightTransactions(_ context.Context, req *tari.GetBlockHeightTransactionsRequest) (*tari.GetBlockHeightTransactionsResponse, error) {
	if req.GetBlockHeight() != s.receipt.MinedInBlockHeight {
		return nil, status.Error(codes.InvalidArgument, "expected receipt lookup at the Tari height")
	}
	return &tari.GetBlockHeightTransactionsResponse{Transactions: []*tari.TransactionInfo{s.receipt}}, nil
}

func TestAuxiliaryGRPCCanonicalWalletReceipt(t *testing.T) {
	const rxmHeight, tariHeight, reward, target = 3100000, 4096, 876543, 1240
	nodeAddr, walletAddr, hash := auxiliaryTestRPCs(t, tariHeight, reward, target)
	node, err := chain.NewTariVerifier(nodeAddr)
	if err != nil {
		t.Fatal(err)
	}
	w, err := wallet.NewTariWalletGRPC(walletAddr)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	got, err := node.MergeMinedLeg().Verify(ctx, hash, rxmHeight)
	if err != nil || !got.Found || got.Orphaned || got.ChainHeight != tariHeight || got.CanonicalHash != hash ||
		got.Reward != reward || got.TargetDifficulty != target || got.Confirmations != 120 || len(got.CanonicalOutputs) != 1 {
		t.Fatalf("unexpected auxiliary block %+v, err=%v", got, err)
	}
	if confirmed, err := w.ConfirmCoinbase(ctx, got.ChainHeight, got.Reward, got.CanonicalOutputs); err != nil || !confirmed {
		t.Fatalf("canonical receipt confirmed=%v, err=%v", confirmed, err)
	}
	// A receipt at the same height with the same amount cannot prove
	// ownership after a reorg if the winning block has another output.
	other := bytes.Clone(got.CanonicalOutputs[0])
	other[0] ^= 1
	if confirmed, err := w.ConfirmCoinbase(ctx, got.ChainHeight, got.Reward, [][]byte{other}); err != nil || confirmed {
		t.Fatalf("unrelated receipt confirmed=%v, err=%v", confirmed, err)
	}
}
