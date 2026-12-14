// Copyright and license: see repository LICENSE (MIT).
package chain

import (
	"context"
	"fmt"
	"io"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"google.golang.org/grpc"
)

// Use the generated client directly so every read inherits the deadline
// and cancellation of the verification pass.
type tariNodeRPCAdapter struct {
	client tari_generated.BaseNodeClient
}

func (a tariNodeRPCAdapter) GetTipInfo(ctx context.Context) (*tari_generated.TipInfoResponse, error) {
	return a.client.GetTipInfo(ctx, &tari_generated.Empty{})
}

func (a tariNodeRPCAdapter) GetHeaderByHash(ctx context.Context, hash []byte) (*tari_generated.BlockHeaderResponse, error) {
	return a.client.GetHeaderByHash(ctx, &tari_generated.GetHeaderByHashRequest{Hash: hash})
}

func (a tariNodeRPCAdapter) GetBlockByHeight(ctx context.Context, heights []uint64) ([]*tari_generated.Block, error) {
	if len(heights) != 1 {
		return nil, fmt.Errorf("expected exactly one Tari block height")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := a.client.GetBlocks(ctx, &tari_generated.GetBlocksRequest{Heights: heights})
	if err != nil {
		return nil, err
	}
	row, err := singleResponse(stream)
	if err != nil {
		return nil, err
	}
	if row.GetBlock().GetHeader() == nil || row.GetBlock().GetHeader().GetHeight() != heights[0] {
		return nil, fmt.Errorf("missing canonical block at Tari height %d", heights[0])
	}
	return []*tari_generated.Block{row.GetBlock()}, nil
}

func (a tariNodeRPCAdapter) GetNetworkDiff(ctx context.Context, height uint64) (*tari_generated.NetworkDifficultyResponse, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := a.client.GetNetworkDifficulty(ctx, &tari_generated.HeightRequest{StartHeight: height, EndHeight: height})
	if err != nil {
		return nil, err
	}
	row, err := singleResponse(stream)
	if err != nil {
		return nil, err
	}
	if row.GetHeight() != height {
		return nil, fmt.Errorf("missing network difficulty at Tari height %d", height)
	}
	return row, nil
}

// A query for one height must end cleanly after its first response.
// Read at most two messages. The caller cancels the stream on return,
// including when the server sent an unexpected second row.
func singleResponse[T any](stream grpc.ServerStreamingClient[T]) (*T, error) {
	row, err := stream.Recv()
	if err == io.EOF {
		return nil, fmt.Errorf("empty response stream")
	}
	if err != nil {
		return nil, err
	}
	_, err = stream.Recv()
	if err == nil {
		return nil, fmt.Errorf("multiple responses for a single height")
	}
	if err != io.EOF {
		return nil, err
	}
	return row, nil
}
