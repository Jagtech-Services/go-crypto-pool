// Copyright and license: see repository LICENSE (MIT).
package leaflib

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestManagedConcurrentCloseKeepsFirstReason(t *testing.T) {
	// Pause the first caller at cancellation and give a cleanup caller
	// the socket teardown. Omit the watcher so it cannot win closeOnce.
	conn, peer := net.Pipe()
	defer peer.Close()
	started, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	var reported string
	mc := &ManagedConnection{
		conn: conn,
		cancel: func() {
			if first.CompareAndSwap(false, true) {
				close(started)
				<-resume
			}
		},
		onClose: func(_ *ManagedConnection, reason string) { reported = reason },
	}
	go func() {
		defer close(done)
		mc.Close("invalid login")
	}()
	<-started
	mc.Close("session ended")
	close(resume)
	<-done
	if got := mc.CloseReason(); got != "invalid login" || reported != got {
		t.Fatalf("close reason=%q callback=%q, want invalid login", got, reported)
	}
}

func TestWriteWithinRetainsQueuedBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := net.Pipe()
		defer peer.Close()
		mc := newManagedConnection(t.Context(), 1, conn, 0, nil)
		defer mc.Close("done")
		payload := []byte("A")
		start := time.Now()
		if err := mc.WriteWithin(payload, time.Second); !errors.Is(err, ErrWriteTimeout) {
			t.Fatalf("stalled peer: %v", err)
		}
		if elapsed := time.Since(start); elapsed != time.Second {
			t.Fatalf("write blocked for %s", elapsed)
		}
		payload[0] = 'X'
		if err := mc.TryWrite([]byte("B")); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 2)
		if _, err := io.ReadFull(peer, buf); err != nil || string(buf) != "AB" {
			t.Fatalf("queued bytes = %q, %v", buf, err)
		}
	})
}

// Hold the result of a successful socket write until after teardown starts.
// This makes the race between the writer and the close signal deterministic.
type delayedWriteResult struct {
	net.Conn
	release chan struct{}
}

func (c delayedWriteResult) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	<-c.release
	return n, err
}

func TestManagedWriteDuringClose(t *testing.T) {
	for _, tc := range []struct {
		name    string
		bounded bool
	}{
		{"completed write wins over cancellation", false},
		{"deadline still applies while closing", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn, peer := net.Pipe()
				defer peer.Close()
				release := make(chan struct{})
				mc := newManagedConnection(t.Context(), 1, delayedWriteResult{conn, release}, 0, nil)
				result := make(chan error, 1)
				go func() {
					if tc.bounded {
						result <- mc.WriteWithin([]byte("x"), time.Second)
					} else {
						result <- mc.Write([]byte("x"))
					}
				}()
				if _, err := io.ReadFull(peer, make([]byte, 1)); err != nil {
					t.Fatal(err)
				}
				go mc.Close("session finished")
				synctest.Wait()
				time.Sleep(2 * time.Second)
				synctest.Wait()
				if tc.bounded {
					select {
					case err := <-result:
						if !errors.Is(err, ErrWriteTimeout) {
							t.Errorf("bounded write during shutdown: %v", err)
						}
					default:
						t.Error("deadline missed while waiting for writer exit")
					}
				}
				close(release)
				if !tc.bounded {
					if err := <-result; err != nil {
						t.Errorf("completed write reported failure: %v", err)
					}
				}
				synctest.Wait()
				mc.Close("redundant close")
				if got := mc.CloseReason(); got != "session finished" {
					t.Fatalf("lost caller's close reason: %q", got)
				}
			})
		})
	}
}

// cancelAtPushCheck simulates teardown just after the fast path has read a
// live context. A drained queue still has room even after the writer exits.
type cancelAtPushCheck struct {
	context.Context
	cancel context.CancelFunc
}

func (c cancelAtPushCheck) Err() error {
	err := c.Context.Err()
	c.cancel()
	return err
}

func TestTryWriteCancelledWhileEnqueuing(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mc := &ManagedConnection{
		ctx:     cancelAtPushCheck{ctx, cancel},
		writeCh: make(chan writeRequest, 1),
	}
	if err := mc.TryWrite([]byte("job")); !errors.Is(err, ErrConnectionClosed) {
		t.Fatalf("push during teardown returned %v, want ErrConnectionClosed", err)
	}
}

func TestManagedQueueOverflowClosesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := net.Pipe()
		defer peer.Close()
		cm := NewConnectionManager(t.Context(), ManagerConfig{})
		defer cm.Shutdown()
		mc, err := cm.Accept(t.Context(), conn)
		if err != nil {
			t.Fatal(err)
		}
		if err := mc.TryWrite([]byte("stalled")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // The writer is stalled on the unread pipe.
		for range OutboundQueueDepth {
			if err := mc.TryWrite([]byte("queued")); err != nil {
				t.Fatal(err)
			}
		}
		if err := mc.WriteWithin([]byte("blocked"), time.Second); !errors.Is(err, ErrWriteTimeout) {
			t.Fatalf("full queue: %v", err)
		}
		results := make(chan error, 8)
		for range cap(results) {
			go func() { results <- mc.TryWrite([]byte("overflow")) }()
		}
		synctest.Wait()
		close(results)
		overflows := 0
		for err := range results {
			switch err {
			case ErrPushQueueOverflow:
				overflows++
			case ErrConnectionClosed:
			default:
				t.Errorf("unexpected push result: %v", err)
			}
		}
		if overflows != 1 || cm.Count() != 0 || !mc.IsClosed() || mc.CloseReason() != CloseReasonPushQueueOverflow {
			t.Fatalf("overflows=%d tracked=%d closed=%v reason=%q", overflows, cm.Count(), mc.IsClosed(), mc.CloseReason())
		}
	})
}
