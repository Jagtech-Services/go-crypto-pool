// Copyright and license: see repository LICENSE (MIT).
package wallet

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

func confirmedCoinbase(output []byte) *tari_generated.TransactionInfo {
	return &tari_generated.TransactionInfo{
		Status:             tari_generated.TransactionStatus_TRANSACTION_STATUS_COINBASE_CONFIRMED,
		Direction:          tari_generated.TransactionDirection_TRANSACTION_DIRECTION_INBOUND,
		MinedInBlockHeight: 123,
		Amount:             1007, // 1000 subsidy plus 7 in block fees.
		OutputCommitments:  [][]byte{output},
	}
}

func TestTariWalletGRPC_ConfirmCoinbase(t *testing.T) {
	output, other := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	canonical := [][]byte{other, bytes.Clone(output)}
	confirmed := confirmedCoinbase(output)
	locked := confirmedCoinbase(output)
	locked.Status = tari_generated.TransactionStatus_TRANSACTION_STATUS_COINBASE_CONFIRMED_LOCKED
	wrongHeight := confirmedCoinbase(output)
	wrongHeight.MinedInBlockHeight++
	unrelated := confirmedCoinbase(bytes.Repeat([]byte{3}, 32))
	multiple := confirmedCoinbase(output)
	multiple.OutputCommitments = append(multiple.OutputCommitments, other)
	unavailable := errors.New("wallet unavailable")
	for _, tt := range []struct {
		name          string
		rows          []*tari_generated.TransactionInfo
		rpcErr        error
		want, wantErr bool
	}{
		{"confirmed among unrelated rows", []*tari_generated.TransactionInfo{nil, wrongHeight, confirmed, unrelated}, nil, true, false},
		{"confirmed locked", []*tari_generated.TransactionInfo{locked}, nil, true, false},
		{"no transactions", nil, nil, false, false},
		{"nil transaction", []*tari_generated.TransactionInfo{nil}, nil, false, false},
		{"wrong height", []*tari_generated.TransactionInfo{wrongHeight}, nil, false, false},
		{"wrong output", []*tari_generated.TransactionInfo{unrelated}, nil, false, false},
		{"duplicate transaction", []*tari_generated.TransactionInfo{confirmed, confirmed}, nil, false, true},
		{"two matching transactions", []*tari_generated.TransactionInfo{confirmed, confirmedCoinbase(other)}, nil, false, true},
		{"two outputs sharing one amount", []*tari_generated.TransactionInfo{multiple}, nil, false, true},
		{"partial response with RPC error", []*tari_generated.TransactionInfo{confirmed}, unavailable, false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			w := &TariWalletGRPC{getTransactionsInBlock: func(_ context.Context, height uint64) ([]*tari_generated.TransactionInfo, error) {
				if height != 123 {
					t.Errorf("queried height %d, want 123", height)
				}
				return tt.rows, tt.rpcErr
			}}
			got, err := w.ConfirmCoinbase(t.Context(), 123, 1007, canonical)
			if got != tt.want || (err != nil) != tt.wantErr || (tt.rpcErr != nil && !errors.Is(err, tt.rpcErr)) {
				t.Fatalf("got (%v, %v), want confirmed=%v error=%v", got, err, tt.want, tt.wantErr)
			}
		})
	}
}

func TestTariWalletGRPC_ConfirmCoinbaseRejectsIncompleteEvidence(t *testing.T) {
	output := bytes.Repeat([]byte{1}, 32)
	for _, tt := range []struct {
		name   string
		change func(*tari_generated.TransactionInfo)
	}{
		{"created", func(tx *tari_generated.TransactionInfo) {
			tx.Status = tari_generated.TransactionStatus_TRANSACTION_STATUS_COINBASE
		}},
		{"unconfirmed", func(tx *tari_generated.TransactionInfo) {
			tx.Status = tari_generated.TransactionStatus_TRANSACTION_STATUS_COINBASE_UNCONFIRMED
		}},
		{"orphaned", func(tx *tari_generated.TransactionInfo) {
			tx.Status = tari_generated.TransactionStatus_TRANSACTION_STATUS_COINBASE_NOT_IN_BLOCK_CHAIN
		}},
		{"ordinary payment", func(tx *tari_generated.TransactionInfo) {
			tx.Status = tari_generated.TransactionStatus_TRANSACTION_STATUS_MINED_CONFIRMED
		}},
		{"unknown direction", func(tx *tari_generated.TransactionInfo) { tx.Direction = 0 }},
		{"outbound", func(tx *tari_generated.TransactionInfo) {
			tx.Direction = tari_generated.TransactionDirection_TRANSACTION_DIRECTION_OUTBOUND
		}},
		{"cancelled", func(tx *tari_generated.TransactionInfo) { tx.IsCancelled = true }},
		{"rejected", func(tx *tari_generated.TransactionInfo) { tx.RejectedReason = "rejected" }},
		{"missing height", func(tx *tari_generated.TransactionInfo) { tx.MinedInBlockHeight = 0 }},
		{"subsidy only", func(tx *tari_generated.TransactionInfo) { tx.Amount, tx.Fee = 1000, 7 }},
		{"excess amount", func(tx *tari_generated.TransactionInfo) { tx.Amount++ }},
		{"input only", func(tx *tari_generated.TransactionInfo) {
			tx.InputCommitments, tx.OutputCommitments = tx.OutputCommitments, nil
		}},
		{"nil commitment", func(tx *tari_generated.TransactionInfo) { tx.OutputCommitments[0] = nil }},
		{"short commitment", func(tx *tari_generated.TransactionInfo) { tx.OutputCommitments[0] = output[:31] }},
		{"long commitment", func(tx *tari_generated.TransactionInfo) { tx.OutputCommitments[0] = append(bytes.Clone(output), 0) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tx := confirmedCoinbase(output)
			tt.change(tx)
			w := &TariWalletGRPC{getTransactionsInBlock: func(context.Context, uint64) ([]*tari_generated.TransactionInfo, error) {
				return []*tari_generated.TransactionInfo{tx}, nil
			}}
			if got, err := w.ConfirmCoinbase(t.Context(), 123, 1007, [][]byte{output}); got || err != nil {
				t.Fatalf("got (%v, %v), want (false, nil)", got, err)
			}
		})
	}
}

func TestTariWalletGRPC_ConfirmCoinbaseValidatesBeforeRPC(t *testing.T) {
	w := &TariWalletGRPC{getTransactionsInBlock: func(context.Context, uint64) ([]*tari_generated.TransactionInfo, error) {
		t.Error("unexpected wallet lookup")
		return nil, nil
	}}
	output := bytes.Repeat([]byte{1}, 32)
	valid := [][]byte{output}
	for _, tt := range []struct {
		height, reward int64
		outputs        [][]byte
	}{
		{0, 1007, valid}, {-1, 1007, valid}, {123, 0, valid}, {123, -1, valid},
		{123, 1007, nil}, {123, 1007, [][]byte{nil}}, {123, 1007, [][]byte{make([]byte, 32)}},
		{123, 1007, [][]byte{output, output[:31]}}, {123, 1007, [][]byte{output, bytes.Clone(output)}},
	} {
		if got, err := w.ConfirmCoinbase(t.Context(), tt.height, tt.reward, tt.outputs); got || err == nil {
			t.Errorf("got (%v, %v) for invalid input %+v", got, err, tt)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := w.ConfirmCoinbase(ctx, 123, 1007, valid); got || !errors.Is(err, context.Canceled) {
		t.Errorf("pre-canceled lookup got (%v, %v)", got, err)
	}
}

func TestTariWalletGRPC_ConfirmCoinbaseBoundsStalledRPC(t *testing.T) {
	for _, tt := range []struct {
		name                             string
		timeout, parentTimeout, wantWait time.Duration
		wantErr                          error
	}{
		{"default", 0, 0, DefaultTimeout, context.DeadlineExceeded},
		{"configured", 2 * time.Second, 0, 2 * time.Second, context.DeadlineExceeded},
		{"caller deadline", 2 * time.Second, time.Second, time.Second, context.DeadlineExceeded},
		{"caller cancellation", 2 * time.Second, 0, 0, context.Canceled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tt.parentTimeout > 0 {
					var stop context.CancelFunc
					ctx, stop = context.WithTimeout(ctx, tt.parentTimeout)
					defer stop()
				}
				output := bytes.Repeat([]byte{1}, 32)
				release := make(chan struct{})
				defer close(release)
				called := make(chan context.Context, 1)
				w := &TariWalletGRPC{readTimeout: tt.timeout, getTransactionsInBlock: func(rpcCtx context.Context, _ uint64) ([]*tari_generated.TransactionInfo, error) {
					called <- rpcCtx
					if tt.wantErr == context.Canceled {
						cancel()
					}
					<-release // Even a client ignoring cancellation must not block the caller.
					return []*tari_generated.TransactionInfo{confirmedCoinbase(output)}, nil
				}}
				start := time.Now()
				got, err := w.ConfirmCoinbase(ctx, 123, 1007, [][]byte{output})
				if got || !errors.Is(err, tt.wantErr) || time.Since(start) != tt.wantWait {
					t.Fatalf("got (%v, %v) after %s, want (false, %v) after %s", got, err, time.Since(start), tt.wantErr, tt.wantWait)
				}
				if rpcCtx := <-called; !errors.Is(rpcCtx.Err(), tt.wantErr) {
					t.Errorf("RPC context error = %v, want %v", rpcCtx.Err(), tt.wantErr)
				}
			})
		})
	}
}
