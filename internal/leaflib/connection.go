package leaflib

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// ErrConnectionClosed is returned by ManagedConnection operations once the
// connection has been closed (by either side, or by idle timeout).
var ErrConnectionClosed = errors.New("leaflib: connection closed")

// ErrPushQueueOverflow reports the push that triggered a disconnect.
var ErrPushQueueOverflow = errors.New("leaflib: outbound push queue overflow (peer not draining)")

// ErrWriteTimeout means the caller ran out of time waiting for queue space
// or for the writer's result. In the former case nothing was enqueued.
// In the latter case the write may still complete, so retrying can duplicate it.
var ErrWriteTimeout = errors.New("leaflib: write not completed within bound")

// The Stratum read loop maps these close reasons to connection metrics.
const (
	// CloseReasonIdleTimeout is set when readIdleWatchdog reaped a
	// connection that produced no successful Read() for idleTimeout.
	CloseReasonIdleTimeout = "idle timeout"

	// CloseReasonPushQueueOverflow is set when TryWrite found this
	// connection's bounded outbound queue full and disconnected the
	// peer.
	CloseReasonPushQueueOverflow = "push queue overflow"
)

const outboundQueueDepth = 64

type writeRequest struct {
	payload []byte
	done    chan error // nil for asynchronous pushes
}

// ManagedConnection serializes writes and owns a single peer's lifetime.
type ManagedConnection struct {
	id     uint64
	conn   net.Conn
	remote net.Addr

	idleTimeout time.Duration

	ctx    context.Context
	cancel context.CancelFunc

	closeOnce   sync.Once
	closeErr    error
	closeReason string
	reasonMu    sync.RWMutex

	writeCh  chan writeRequest
	writerWG sync.WaitGroup
	// writerExited is closed when writerLoop returns. After it closes no
	// queued request will ever get a reply, so write() can stop waiting.
	writerExited chan struct{}
	closed       atomic.Bool

	// lastActivityNano records the UnixNano timestamp of the most
	// recent successful Read() call. The watchdog goroutine compares
	// time.Now() against this value to detect genuine read idle, not
	// just "we were slow to get back to the next Read() call."
	lastActivityNano atomic.Int64

	// Each trigger records its cause before cancelling the context.
	// The goroutine that wins closeOnce can be a different caller.
	idleTimeoutTriggered       atomic.Bool
	pushQueueOverflowTriggered atomic.Bool
	requestedCloseReason       atomic.Pointer[string]

	onClose func(*ManagedConnection, string)
}

// newManagedConnection constructs a ManagedConnection and starts its
// writer goroutine. parentCtx is typically the ConnectionManager's own
// lifetime context; the connection gets a derived, independently
// cancellable context so a single bad connection can be torn down without
// affecting any other connection or the manager itself.
func newManagedConnection(parentCtx context.Context, id uint64, conn net.Conn, idleTimeout time.Duration, onClose func(*ManagedConnection, string)) *ManagedConnection {
	ctx, cancel := context.WithCancel(parentCtx)
	mc := &ManagedConnection{
		id:          id,
		conn:        conn,
		remote:      conn.RemoteAddr(),
		idleTimeout: idleTimeout,
		ctx:         ctx,
		cancel:      cancel,
		writeCh:     make(chan writeRequest, outboundQueueDepth),
		onClose:     onClose,
	}

	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(30 * time.Second)
	}

	// Record initial activity timestamp to start the idle-timeout
	// window. The watchdog goroutine below will close the connection
	// if no Read() succeeds within idleTimeout of this point.
	mc.lastActivityNano.Store(time.Now().UnixNano())

	mc.armWriteDeadline()

	mc.writerExited = make(chan struct{})
	mc.writerWG.Add(1)
	go mc.writerLoop()

	if mc.idleTimeout > 0 {
		go mc.readIdleWatchdog()
	}

	go func() {
		<-ctx.Done()
		mc.doClose()
	}()

	return mc
}

// ID returns the manager-assigned connection identifier.
func (mc *ManagedConnection) ID() uint64 { return mc.id }

// RemoteAddr returns the remote address captured at accept time.
func (mc *ManagedConnection) RemoteAddr() net.Addr { return mc.remote }

// LocalAddr returns the underlying connection's local (server-side)
// address -- i.e. which listener/port this connection was accepted on.
// Used by cmd/leaf-direct's legacy-mode /poolCheckin heartbeat to build
// a real per-port connected-miner-count breakdown (see
// internal/leaflib/legacytransport/checkin.go) without this package
// needing to know anything about "ports" as a concept itself.
func (mc *ManagedConnection) LocalAddr() net.Addr { return mc.conn.LocalAddr() }

// Context is cancelled when teardown starts. A caller that reads EOF
// is responsible for closing the connection.
func (mc *ManagedConnection) Context() context.Context { return mc.ctx }

func (mc *ManagedConnection) readIdleWatchdog() {
	// Wake every idleTimeout/4 so a genuinely idle peer is reaped
	// within ~1.25x idleTimeout (worst case: peer goes idle just after
	// a watchdog tick, next tick fires at +idleTimeout/4, detects idle
	// duration of idleTimeout/4, waits another 3 ticks = idleTimeout).
	ticker := time.NewTicker(max(time.Nanosecond, mc.idleTimeout/4))
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			lastNano := mc.lastActivityNano.Load()
			if lastNano == 0 {
				// Connection closed or not yet initialized
				// (shouldn't happen: newManagedConnection stores
				// an initial timestamp, and this goroutine is
				// started after that, but be defensive).
				continue
			}
			idleDuration := time.Since(time.Unix(0, lastNano))
			if idleDuration > mc.idleTimeout {
				// Genuine idle detected: no successful Read() for
				// > idleTimeout. Mark the idle-timeout flag so the
				// teardown goroutine knows to record "idle timeout"
				// as the close reason (for metrics classification),
				// then cancel the connection's context to trigger
				// teardown.
				mc.idleTimeoutTriggered.Store(true)
				mc.cancel()
				return
			}
		case <-mc.ctx.Done():
			// Connection closing for some other reason (explicit
			// Close, manager shutdown, etc.). Stop watchdog.
			return
		}
	}
}

func (mc *ManagedConnection) armWriteDeadline() {
	if mc.idleTimeout <= 0 {
		return
	}
	_ = mc.conn.SetWriteDeadline(time.Now().Add(mc.idleTimeout))
}

// Read refreshes the idle watchdog on a successful read. Outbound writes
// do not extend the read idle interval.
func (mc *ManagedConnection) Read(p []byte) (int, error) {
	if mc.closed.Load() {
		return 0, ErrConnectionClosed
	}
	n, err := mc.conn.Read(p)
	if err != nil {
		return n, err
	}
	mc.lastActivityNano.Store(time.Now().UnixNano())
	return n, nil
}

// Write queues a copy of payload and waits for the socket write result.
func (mc *ManagedConnection) Write(payload []byte) error {
	return mc.write(payload, nil)
}

// WriteWithin shares one time budget between enqueue and completion.
// See ErrWriteTimeout for the delivery semantics.
func (mc *ManagedConnection) WriteWithin(payload []byte, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	return mc.write(payload, timer.C)
}

func (mc *ManagedConnection) write(payload []byte, timeout <-chan time.Time) error {
	if mc.closed.Load() {
		return ErrConnectionClosed
	}

	// Copy payload: the writer goroutine may send it asynchronously
	// relative to whatever the caller does with its buffer next, so we
	// need an immutable copy queued for later delivery.
	buf := make([]byte, len(payload))
	copy(buf, payload)

	req := writeRequest{payload: buf, done: make(chan error, 1)}

	select {
	case mc.writeCh <- req:
	case <-mc.ctx.Done():
		return ErrConnectionClosed
	case <-timeout:
		return ErrWriteTimeout
	}

	select {
	case err := <-req.done:
		return err
	case <-timeout:
		select {
		case err := <-req.done:
			return err
		default:
			return ErrWriteTimeout
		}
	case <-mc.ctx.Done():
		// The request is already queued, so the writer goroutine will
		// either write it and reply, or fail it in drainPendingWrites.
		// Wait for that answer instead of guessing: a peer that reads
		// the payload, replies and hangs up (a login round trip) can
		// cancel ctx before the writer has reported its successful
		// write. Only once the writer has exited without replying (the
		// request was enqueued after the final drain) is the payload
		// known to be unsent.
		select {
		case err := <-req.done:
			return err
		case <-timeout:
			return ErrWriteTimeout
		case <-mc.writerExited:
			select {
			case err := <-req.done:
				return err
			default:
				return ErrConnectionClosed
			}
		}
	}
}

// TryWrite queues a push without blocking. A full queue disconnects the
// slow peer so one connection cannot stall a broadcast.
func (mc *ManagedConnection) TryWrite(payload []byte) error {
	// Fast-path rejection for an already-dead connection, so a late
	// fan-out push neither allocates nor mislabels a shutdown as an
	// overflow.
	if mc.closed.Load() || mc.ctx.Err() != nil {
		return ErrConnectionClosed
	}

	// The writer can outlive this call, so queue an immutable copy.
	buf := make([]byte, len(payload))
	copy(buf, payload)

	// done is deliberately nil: nobody waits for this write's outcome.
	// writerLoop/doWrite/drainPendingWrites all treat a nil done as
	// "fire and forget" and skip the result handoff entirely.
	select {
	case mc.writeCh <- writeRequest{payload: buf}:
		// Teardown may have drained the queue since the fast-path check.
		// A send into that space cannot be counted as an accepted push.
		if mc.ctx.Err() != nil {
			return ErrConnectionClosed
		}
		return nil
	default:
	}

	// Queue full. Re-check for an in-flight teardown first: a
	// connection already being closed has a writer goroutine that has
	// stopped draining, so a full queue there means "closing", not
	// "dead peer".
	if mc.ctx.Err() != nil {
		return ErrConnectionClosed
	}

	// Exactly one caller wins and performs the disconnect; every other
	// concurrent overflower falls through to ErrConnectionClosed on the
	// cancelled context below.
	if !mc.pushQueueOverflowTriggered.CompareAndSwap(false, true) {
		return ErrConnectionClosed
	}
	mc.cancel()
	return ErrPushQueueOverflow
}

func (mc *ManagedConnection) writerLoop() {
	defer mc.writerWG.Done()
	defer close(mc.writerExited)
	for {
		select {
		case req := <-mc.writeCh:
			mc.doWrite(req)
		case <-mc.ctx.Done():
			mc.drainPendingWrites()
			return
		}
	}
}

// doWrite reports its result to the caller for synchronous writes.
func (mc *ManagedConnection) doWrite(req writeRequest) {
	if mc.closed.Load() {
		req.reply(ErrConnectionClosed)
		return
	}
	mc.armWriteDeadline()
	_, err := mc.conn.Write(req.payload)
	if err == nil {
		mc.armWriteDeadline()
	}
	req.reply(err)
}

func (r writeRequest) reply(err error) {
	if r.done == nil {
		return
	}
	r.done <- err
}

// drainPendingWrites empties writeCh without touching the socket. Called
// exactly once, by writerLoop, on context cancellation. Blocking-Write
// requests are failed with ErrConnectionClosed (so their callers wake
// instead of hanging until their own ctx.Done() select fires); TryWrite
// requests are discarded. Either way the loop runs to `default` and
// returns, so writerLoop always exits and writerWG.Wait() in Close()
// always completes — no goroutine leak even with a completely full
// queue at close time.
func (mc *ManagedConnection) drainPendingWrites() {
	for {
		select {
		case req := <-mc.writeCh:
			req.reply(ErrConnectionClosed)
		default:
			return
		}
	}
}

// Close preserves the first explicit reason, cancels pending work and
// waits for the writer and socket teardown to finish.
func (mc *ManagedConnection) Close(reason string) error {
	mc.requestedCloseReason.CompareAndSwap(nil, &reason)
	mc.cancel()
	mc.writerWG.Wait()
	mc.doClose()
	return mc.closeErr
}

func (mc *ManagedConnection) doClose() {
	mc.closeOnce.Do(func() {
		// A later session cleanup or the context watcher can win the
		// teardown race. Both must publish the same cause to the manager.
		reason := "context cancelled"
		switch {
		case mc.pushQueueOverflowTriggered.Load():
			reason = CloseReasonPushQueueOverflow
		case mc.idleTimeoutTriggered.Load():
			reason = CloseReasonIdleTimeout
		default:
			if requested := mc.requestedCloseReason.Load(); requested != nil {
				reason = *requested
			}
		}
		mc.reasonMu.Lock()
		mc.closeReason = reason
		mc.reasonMu.Unlock()
		mc.closed.Store(true)
		mc.closeErr = mc.conn.Close()
		if mc.onClose != nil {
			mc.onClose(mc, reason)
		}
	})
}

// CloseReason returns why the connection was closed (empty if still open).
func (mc *ManagedConnection) CloseReason() string {
	mc.reasonMu.RLock()
	defer mc.reasonMu.RUnlock()
	return mc.closeReason
}

// IsClosed reports whether the connection has finished tearing down.
func (mc *ManagedConnection) IsClosed() bool { return mc.closed.Load() }

// QueuedWrites reports how many outbound writes are queued and not yet
// picked up by the writer goroutine (at most outboundQueueDepth).
func (mc *ManagedConnection) QueuedWrites() int { return len(mc.writeCh) }

// OutboundQueueDepth is the capacity of a ManagedConnection's outbound
// queue; TryWrite treats a full queue as a dead peer.
const OutboundQueueDepth = outboundQueueDepth

// String implements fmt.Stringer for logging convenience.
func (mc *ManagedConnection) String() string {
	return fmt.Sprintf("conn#%d(%s)", mc.id, mc.remote)
}
