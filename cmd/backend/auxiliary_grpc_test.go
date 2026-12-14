// Copyright and license: see repository LICENSE (MIT).
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/chain"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/wallet"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
	tari "github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Each invocation gets its own loopback services.
func auxiliaryTestRPCs(t *testing.T, height, reward, difficulty uint64) (nodeAddr, walletAddr, hash string) {
	t.Helper()
	return auxiliaryFixture(t, height, reward, difficulty, tari.OutputType_COINBASE)
}

func auxiliaryFixture(t *testing.T, height, reward, difficulty uint64, receiptType tari.OutputType, opts ...grpc.ServerOption) (nodeAddr, walletAddr, hash string) {
	t.Helper()
	digest := sha256.Sum256([]byte(fmt.Sprintf("%s/%d/%d/%d", t.Name(), height, reward, difficulty)))
	coinbase := sha256.Sum256(digest[:])
	standard := sha256.Sum256(coinbase[:])
	commitment := coinbase
	if receiptType == tari.OutputType_STANDARD {
		commitment = standard
	}
	block := &tari.Block{
		Header: &tari.BlockHeader{
			Hash:   digest[:],
			Height: height,
			Pow:    &tari.ProofOfWork{PowAlgo: uint64(tari.PowAlgo_POW_ALGOS_RANDOMXM)},
		},
		Body: &tari.AggregateBody{Outputs: []*tari.TransactionOutput{
			{Features: &tari.OutputFeatures{OutputType: uint32(tari.OutputType_STANDARD)}, Commitment: standard[:]},
			{Features: &tari.OutputFeatures{OutputType: uint32(tari.OutputType_COINBASE)}, Commitment: coinbase[:]},
		}},
	}
	node := grpc.NewServer(opts...)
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

func (s *auxiliaryNodeServer) GetTipInfo(context.Context, *tari.Empty) (*tari.TipInfoResponse, error) {
	return &tari.TipInfoResponse{
		InitialSyncAchieved: true,
		Metadata:            &tari.MetaData{BestBlockHeight: s.block.Header.Height + 120},
	}, nil
}

func (s *auxiliaryNodeServer) GetNetworkState(context.Context, *tari.GetNetworkStateRequest) (*tari.GetNetworkStateResponse, error) {
	return &tari.GetNetworkStateResponse{
		TariRandomxEstimatedHashRate: 123,
		Sha3XEstimatedHashRate:       456,
		CuckarooEstimatedHashRate:    &tari.UDecimalValue{Units: 789},
	}, nil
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

func auxiliaryVerifier(t *testing.T, addr string) *chain.TariVerifier {
	t.Helper()
	conn, err := dialTariNode(addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("closing test node: %v", err)
		}
	})
	return chain.NewTariVerifier(tari.NewBaseNodeClient(conn))
}

func TestAuxiliaryGRPCCanonicalWalletReceipt(t *testing.T) {
	const rxmHeight, tariHeight, reward, target = 3100000, 4096, 876543, 1240
	nodeAddr, walletAddr, hash := auxiliaryTestRPCs(t, tariHeight, reward, target)
	node := auxiliaryVerifier(t, nodeAddr)
	w, err := wallet.NewTariWalletGRPC(walletAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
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

func TestAuxiliaryGRPCNativeHeightAndTip(t *testing.T) {
	const height = 4096
	digest := sha256.Sum256([]byte("native Tari header"))
	hash := hex.EncodeToString(digest[:])
	server := grpc.NewServer()
	tari.RegisterBaseNodeServer(server, &auxiliaryNodeServer{
		block: &tari.Block{Header: &tari.BlockHeader{
			Hash: digest[:], Height: height,
			Pow: &tari.ProofOfWork{PowAlgo: uint64(tari.PowAlgo_POW_ALGOS_RANDOMXT)},
		}}, reward: 876543, difficulty: 1240,
	})
	addr := serveAuxiliaryRPC(t, server)
	conn, err := dialTariNode(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := tari.NewBaseNodeClient(conn)
	cfg := config{tariGRPCAddr: addr, unlockerTariMaturity: 60}
	uc, enabled, err := buildUnlockerConfig(cfg, client, nil)
	if err != nil || !enabled || uc.Coins["RXM"].Verifier != nil {
		t.Fatalf("unexpected Tari-only verifier configuration: %+v, %v", uc, err)
	}
	node := uc.Coins["RXT"].Verifier
	aux := uc.MergeMineChainVerifiers["TARI"].Verifier
	for _, algo := range []string{"C29", "SHA3X"} {
		if _, err := uc.Coins[algo].Verifier.Verify(t.Context(), hash, height); err == nil {
			t.Fatalf("%s accepted RXT work", algo)
		}
	}
	if _, err := aux.Verify(t.Context(), hash, height); err == nil {
		t.Fatal("auxiliary verifier accepted native RXT work")
	}
	if _, err := node.Verify(t.Context(), hash, height+1); err == nil {
		t.Fatal("native verifier accepted a different height")
	}
	native, err := node.Verify(t.Context(), hash, height)
	if err != nil || !native.Found || native.Orphaned || native.ChainHeight != height || native.TargetDifficulty != 0 || len(native.CanonicalOutputs) != 0 {
		t.Fatalf("unexpected native result %+v, err=%v", native, err)
	}

	unknown := sha256.Sum256([]byte("unknown header"))
	missing := hex.EncodeToString(unknown[:])
	// A native height can be compared with the node's tip. The same
	// number as an RXM share height cannot establish Tari's sync state.
	got, err := node.Verify(t.Context(), missing, height+121)
	if err != nil || got.Found || !got.NodeBehind {
		t.Fatalf("native result for height above tip: %+v, err=%v", got, err)
	}
	got, err = aux.Verify(t.Context(), missing, height+121)
	if err != nil || got.Found || got.NodeBehind || got.ChainHeight != 0 {
		t.Fatalf("unknown auxiliary header resolved from tip: %+v, err=%v", got, err)
	}

	// Polling and verification share the same live connection. Each native
	// reader must select its own rate without creating a Monero target.
	pc, enabled, err := buildNetworkPollerConfig(cfg, poolpb.Network_NETWORK_TESTNET, client, nil, nil)
	want := map[string]float64{"RXT": 123, "SHA3X": 456, "C29": 789}
	if err != nil || !enabled || len(pc.Targets) != len(want) {
		t.Fatalf("Tari network poller: %+v, err=%v", pc, err)
	}
	for _, target := range pc.Targets {
		state, err := target.Source.FetchNetworkState(t.Context())
		rate, ok := want[target.Algo]
		if err != nil || !ok || target.Network != "TESTNET" || state.Height != height+120 ||
			state.EstimatedHashrateHS == nil || *state.EstimatedHashrateHS != rate {
			t.Fatalf("%s poll returned %+v, err=%v", target.Algo, state, err)
		}
		delete(want, target.Algo)
	}
}

func TestAuxiliaryGRPCStandardOutputCannotProveCoinbase(t *testing.T) {
	const height, reward, target = 4096, 876543, 1240
	nodeAddr, walletAddr, hash := auxiliaryFixture(t, height, reward, target, tari.OutputType_STANDARD)
	node := auxiliaryVerifier(t, nodeAddr)
	w, err := wallet.NewTariWalletGRPC(walletAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	got, err := node.MergeMinedLeg().Verify(t.Context(), hash, 3100000)
	if err != nil || !got.Found || got.Orphaned || len(got.CanonicalOutputs) != 1 {
		t.Fatalf("unexpected canonical evidence %+v, err=%v", got, err)
	}
	// The receipt matches an output in this block by height, amount and
	// commitment, but the node identifies that output as STANDARD.
	if confirmed, err := w.ConfirmCoinbase(t.Context(), got.ChainHeight, got.Reward, got.CanonicalOutputs); err != nil || confirmed {
		t.Fatalf("standard output confirmed=%v, err=%v", confirmed, err)
	}
}

type duplicateTariResponse struct {
	grpc.ServerStream
}

func (s duplicateTariResponse) SendMsg(msg any) error {
	if err := s.ServerStream.SendMsg(msg); err != nil {
		return err
	}
	return s.ServerStream.SendMsg(msg)
}

func TestAuxiliaryGRPCRequiresOneCompleteResponse(t *testing.T) {
	for _, method := range []string{tari.BaseNode_GetBlocks_FullMethodName, tari.BaseNode_GetNetworkDifficulty_FullMethodName} {
		for _, fault := range []string{"empty", "duplicate", "trailing error"} {
			t.Run(method[1:]+"/"+fault, func(t *testing.T) {
				intercept := grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
					if info.FullMethod != method {
						return next(srv, stream)
					}
					switch fault {
					case "empty":
						return nil
					case "duplicate":
						return next(srv, duplicateTariResponse{stream})
					default:
						if err := next(srv, stream); err != nil {
							return err
						}
						return status.Error(codes.Unavailable, "stream interrupted after the first response")
					}
				})
				nodeAddr, _, hash := auxiliaryFixture(t, 4096, 876543, 1240, tari.OutputType_COINBASE, intercept)
				node := auxiliaryVerifier(t, nodeAddr)
				got, err := node.MergeMinedLeg().Verify(t.Context(), hash, 3100000)
				if method == tari.BaseNode_GetBlocks_FullMethodName {
					if err == nil || got.Found || got.Orphaned {
						t.Fatalf("inconclusive block stream accepted: %+v, err=%v", got, err)
					}
				} else if err != nil || !got.Found || got.Orphaned || got.TargetDifficulty != 0 || len(got.CanonicalOutputs) != 1 {
					t.Fatalf("ambiguous difficulty must leave only SOLO evidence: %+v, err=%v", got, err)
				}
			})
		}
	}
}

func TestAuxiliaryGRPCCancelsStalledStreams(t *testing.T) {
	for _, tc := range []struct {
		method string
		limit  time.Duration
	}{
		{tari.BaseNode_GetNetworkDifficulty_FullMethodName, 10 * time.Second},
		{tari.BaseNode_GetBlocks_FullMethodName, 4 * time.Second},
	} {
		t.Run(tc.method[1:], func(t *testing.T) {
			started := make(chan time.Time, 1)
			stopped := make(chan struct{})
			stall := grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
				if err := next(srv, stream); err != nil {
					return err
				}
				if info.FullMethod == tc.method {
					// Leave a valid first response open without EOF. Cancellation
					// must be visible to the server as well as the caller.
					deadline, _ := stream.Context().Deadline()
					started <- deadline
					<-stream.Context().Done()
					close(stopped)
					return stream.Context().Err()
				}
				return nil
			})
			nodeAddr, _, hash := auxiliaryFixture(t, 4096, 876543, 1240, tari.OutputType_COINBASE, stall)
			node := auxiliaryVerifier(t, nodeAddr)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.method == tari.BaseNode_GetBlocks_FullMethodName {
				shorter, stop := context.WithTimeout(ctx, tc.limit)
				defer stop()
				ctx = shorter
			}
			done := make(chan error, 1)
			go func() {
				_, err := node.MergeMinedLeg().Verify(ctx, hash, 3100000)
				done <- err
			}()
			select {
			case deadline := <-started:
				// gRPC rounds the wire timeout to a supported precision.
				if deadline.IsZero() || time.Until(deadline) > tc.limit+100*time.Millisecond {
					t.Fatalf("server deadline %v exceeds verification limit %s", deadline, tc.limit)
				}
				cancel()
			case err := <-done:
				t.Fatalf("verification returned before stream opened: %v", err)
			case <-time.After(2 * time.Second):
				t.Fatal("stream did not start")
			}
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected cancellation, got %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("verification failed to return after cancellation")
			}
			select {
			case <-stopped:
			case <-time.After(2 * time.Second):
				t.Fatal("server stream still running after cancellation")
			}
		})
	}
}
