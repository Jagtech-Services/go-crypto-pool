// Copyright and license: see repository LICENSE (MIT).
package stratum

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	mathrand "math/rand"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/addressflags"
)

// Job is the view of a mode's job type that the session core needs. Each
// mode has its own job struct (solo and direct share one, proxy has
// another); the core only ever asks a job how to recognise a repeat
// delivery.
type Job interface {
	comparable
	// DeliveryKey returns the job id and the share difficulty the job was
	// stamped with. A job whose id and difficulty both match the last
	// one delivered is not sent again.
	DeliveryKey() (id string, difficulty uint64)
	// IssuedAt is when the job was created, for the maximum-job-age
	// check on submit.
	IssuedAt() time.Time
}

// Hooks is what a leaf mode plugs into SessionCore: the few things that
// really differ between solo, direct and proxy. The core calls these;
// everything else in this file is the same for every mode.
//
// Bind must be called with a fully populated Hooks before any core
// method that uses them runs. Each mode's newSession does this.
type Hooks[J Job] struct {
	// Mode is the mode's log prefix: "solo", "direct" or "proxy".
	Mode string
	// GenericProxyVardiff allows generic proxy agents to retarget even
	// when requesting a fixed starting difficulty. XNP has its own rule.
	GenericProxyVardiff bool
	// AdjustLoginDifficulty applies optional upstream constraints.
	AdjustLoginDifficulty func(uint64) uint64
	// Logger receives the session's operational log lines.
	Logger *log.Logger
	// Logf is optional for routine messages. It defaults to Logger.Printf.
	Logf func(format string, args ...any)
	// RejectHTTPRequests closes a misdirected HTTP client on its first
	// request line. Direct and proxy opt in on their Stratum listeners.
	RejectHTTPRequests bool

	LegacyWire func() bool
	// MinUnsolicitedPushInterval is the server's floor between
	// unsolicited job pushes to one session.
	MinUnsolicitedPushInterval func() time.Duration
	// Vardiff is the server's vardiff configuration for this session's
	// port. A zero or negative RetargetInterval selects
	// leaflib.DefaultVardiffConfig's for the loop cadence.
	Vardiff func() leaflib.VardiffConfig
	// Debugf receives debug-only log lines; nil discards them.
	Debugf func(format string, args ...any)
	// LogLabel is extra per-session detail for log lines (solo and
	// direct give the session's extranonce); nil or "" adds nothing.
	LogLabel func() string
	// RecordConnectionError counts a closed connection by category (see
	// ClassifyCloseError).
	RecordConnectionError func(category string)

	// RecordLoginRejection counts a rejected login by reason (the
	// LoginReject* constants).
	RecordLoginRejection func(reason string)
	// RecordRelogin counts a re-login on an already logged-in session.
	RecordRelogin func()
	// AddressFlags returns the server's ban/forced-difficulty cache, or
	// nil when the server has none.
	AddressFlags func() *addressflags.Cache
	// OnRelogin runs during a re-login, before the new identity is
	// stored. The mode discards the job state that belonged to the
	// previous identity. Nil does nothing.
	OnRelogin func()

	// RejectShare records a share rejection under reason (the Reject*
	// constants) and sends the miner the rejection reply.
	RejectShare func(id int, reason, msg string)
	// JobMaxAge is the oldest job a submit may name; zero disables the
	// check.
	JobMaxAge func() time.Duration
	// OnStaleSubmit runs after a submit is refused for naming an unknown
	// or expired job. Nil does nothing.
	OnStaleSubmit func()

	// HandleLogin, HandleGetJob and HandleSubmit are the mode's handlers
	// for the three stateful stratum methods.
	HandleLogin  func(Request)
	HandleGetJob func(Request)
	HandleSubmit func(Request)
	// JobPayload renders a job as the wire payload for this session.
	JobPayload func(J) any
	// JobFor returns the session's current job at the given share
	// difficulty, for DeliverJob.
	JobFor func(ctx context.Context, difficulty uint64) (J, error)
	// Restamp returns a job for this session stamped at a new share
	// difficulty, for a vardiff retarget (see MaybeRetarget). It must not
	// change the session's tracked difficulty; the core stores it once
	// the job exists.
	Restamp func(difficulty uint64) (J, error)
}

// SessionCore is the per-connection state and behaviour that every leaf
// mode shares. Each mode's Session embeds it and adds its own fields
// (job-cache key, trust, upstream job cache, ...).
//
// The fields are exported because the modes live in other packages and
// reach them through the embedded struct; they are not a public API.
type SessionCore[J Job] struct {
	// MC is the managed connection to the miner.
	MC *leaflib.ManagedConnection
	// SessionID is the id returned to the miner at login.
	SessionID string

	LoggedIn atomic.Bool
	// Ident holds the session's *leaflib.MinerIdentity; read it through
	// Identity.
	Ident           atomic.Value
	LoginHistory    *leaflib.LoginHistory
	ReloginDetected atomic.Bool

	// FixedDiff is set when the miner pinned its difficulty at login, so
	// vardiff leaves it alone.
	FixedDiff atomic.Bool

	// Jobs is the bounded history of jobs actually issued to this
	// session; a submit must name one of them.
	Jobs *leaflib.JobHistory[J]

	ShareCount  atomic.Uint64
	BlockCount  atomic.Uint64
	ConnectedAt time.Time

	CurrentDifficulty   atomic.Uint64
	ForcedMinDifficulty atomic.Uint64
	ForcedTargetTime    atomic.Uint64
	HashesAccumulated   atomic.Uint64

	// LastDeliveredJobID (a string) and LastDeliveredDifficulty identify
	// the last job sent, for AlreadyDelivered.
	LastDeliveredJobID      atomic.Value
	LastDeliveredDifficulty atomic.Uint64

	// LastUnsolicitedPushUnixNano is when the last unsolicited job push
	// was sent. UnsolicitedPushNow overrides the clock in tests.
	LastUnsolicitedPushUnixNano atomic.Int64
	UnsolicitedPushNow          func() time.Time

	// PushMu serialises job delivery to this session (login, getjob,
	// template pushes, vardiff re-pushes).
	PushMu sync.Mutex

	InvalidShareGuard *leaflib.InvalidShareGuard

	hooks Hooks[J]
}

// Init sets up one new miner connection before it is published to a server.
func (s *SessionCore[J]) Init(mc *leaflib.ManagedConnection, id string, startingDifficulty uint64, historySize int, guard leaflib.InvalidShareGuardConfig) {
	s.MC, s.SessionID, s.ConnectedAt = mc, id, time.Now()
	s.Jobs = leaflib.NewJobHistory[J](historySize)
	s.Ident.Store(&leaflib.MinerIdentity{})
	s.LoginHistory = leaflib.NewLoginHistory(historySize)
	s.CurrentDifficulty.Store(startingDifficulty)
	s.InvalidShareGuard = leaflib.NewInvalidShareGuard(guard)
}

// WriteShareJSON bounds how long a validation worker waits for a peer.
func (s *SessionCore[J]) WriteShareJSON(v any) {
	leaflib.WriteJSONWithin(s.MC, s.hooks.Logger, s.hooks.Mode, s.SessionID, v, leaflib.ShareReplyWriteBound)
}

// Bind installs the mode's hooks. It must be called before the session
// runs and must not be called concurrently with any other method.
func (s *SessionCore[J]) Bind(h Hooks[J]) {
	s.hooks = h
}

// Identity returns the session's miner identity, or an empty one before
// login.
func (s *SessionCore[J]) Identity() *leaflib.MinerIdentity {
	ident, _ := s.Ident.Load().(*leaflib.MinerIdentity)
	if ident == nil {
		return &leaflib.MinerIdentity{}
	}
	return ident
}

// Run reads newline-delimited requests from the connection and dispatches
// each one until the connection closes or ctx is cancelled. Requests on
// one connection are handled strictly in order.
func (s *SessionCore[J]) Run(ctx context.Context) {
	scanner := bufio.NewScanner(s.MC)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	for scanner.Scan() {
		if ctx.Err() != nil {
			return
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if s.HandleLine(line) {
			// The close is already counted. Do not process buffered
			// headers or classify the resulting read error a second time.
			return
		}
	}
	s.hooks.RecordConnectionError(ClassifyCloseError(scanner.Err(), s.MC))
}

func (s *SessionCore[J]) logf(format string, args ...any) {
	if s.hooks.Logf != nil {
		s.hooks.Logf(format, args...)
		return
	}
	s.hooks.Logger.Printf(format, args...)
}

// HandleLine reports whether it closed the connection. Malformed Stratum
// requests are still dropped without disconnecting the miner.
func (s *SessionCore[J]) HandleLine(line string) (closed bool) {
	if s.hooks.RejectHTTPRequests && leaflib.IsHTTPRequestProbe(line) {
		s.hooks.RecordConnectionError(ConnErrorHTTPRequestProbe)
		s.logf("%s: session %s sent an HTTP request probe, dropping", s.hooks.Mode, s.SessionID)
		s.MC.Close("HTTP request probe detected, not a stratum client")
		return true
	}
	var req Request
	if err := json.Unmarshal([]byte(line), &req); err != nil {
		s.logf("%s: session %s sent unparseable message, dropping: %v", s.hooks.Mode, s.SessionID, err)
		return false
	}
	switch req.Method {
	case "login":
		s.hooks.HandleLogin(req)
	case "getjob":
		s.hooks.HandleGetJob(req)
	case "submit":
		s.hooks.HandleSubmit(req)
	case "keepalived":
		s.WriteGeneralResponse(req.ID, "", "KEEPALIVED")
	default:
		s.WriteGeneralResponse(req.ID, fmt.Sprintf("unknown method: %s", req.Method), "")
	}
	return false
}

// WriteJSON writes v as one line, blocking until it reaches the socket.
func (s *SessionCore[J]) WriteJSON(v any) {
	leaflib.WriteJSON(s.MC, s.hooks.Logger, s.hooks.Mode, s.SessionID, v)
}

// WriteJSONAsync queues v without blocking; a full queue disconnects the
// peer (see leaflib.ManagedConnection.TryWrite).
func (s *SessionCore[J]) WriteJSONAsync(v any) {
	leaflib.WriteJSONAsync(s.MC, s.hooks.Logger, s.hooks.Mode, s.SessionID, v)
}

// WriteGeneralResponse replies to a non-share request in the wire shape
// the server's algo calls for.
func (s *SessionCore[J]) WriteGeneralResponse(id int, errMsg, result string) {
	leaflib.WriteGeneralResponse(s.WriteJSON, s.hooks.LegacyWire(), id, errMsg, result)
}

// PushJob sends job to the miner as an unsolicited "job" notification.
// It is a no-op before login.
func (s *SessionCore[J]) PushJob(job J) {
	leaflib.PushJob(s.WriteJSONAsync, s.LoggedIn.Load(), func() any { return s.hooks.JobPayload(job) })
}

// RecordJob adds job to the session's issued-job history.
func (s *SessionCore[J]) RecordJob(job J) {
	var zero J
	if job == zero {
		return
	}
	id, diff := job.DeliveryKey()
	s.Jobs.Record(id, job)
	s.LastDeliveredJobID.Store(id)
	s.LastDeliveredDifficulty.Store(diff)
}

// OwnJob returns the job with the given id if it was issued to this
// session and is still in its history.
func (s *SessionCore[J]) OwnJob(id string) (J, bool) {
	return s.Jobs.Own(id)
}

// AlreadyDelivered reports whether job is the one most recently sent to
// this session, at the same difficulty.
func (s *SessionCore[J]) AlreadyDelivered(job J) bool {
	var zero J
	if job == zero {
		return false
	}
	id, difficulty := job.DeliveryKey()
	lastID, _ := s.LastDeliveredJobID.Load().(string)
	return leaflib.AlreadyDelivered(id, difficulty, lastID, s.LastDeliveredDifficulty.Load())
}

// UnsolicitedPushNowFunc returns the clock used for the unsolicited-push
// floor.
func (s *SessionCore[J]) UnsolicitedPushNowFunc() func() time.Time {
	if s.UnsolicitedPushNow != nil {
		return s.UnsolicitedPushNow
	}
	return time.Now
}

// UnsolicitedPushAllowed reports whether enough time has passed since the
// last unsolicited push to send another.
func (s *SessionCore[J]) UnsolicitedPushAllowed() bool {
	return leaflib.UnsolicitedPushAllowed(s.LastUnsolicitedPushUnixNano.Load(), s.hooks.MinUnsolicitedPushInterval(), s.UnsolicitedPushNowFunc()())
}

// RecordUnsolicitedPush notes that an unsolicited push was just sent.
func (s *SessionCore[J]) RecordUnsolicitedPush() {
	s.LastUnsolicitedPushUnixNano.Store(s.UnsolicitedPushNowFunc()().UnixNano())
}

// VardiffJitter returns the delay before a session's first vardiff
// evaluation, so sessions that connected together do not all retarget on
// the same tick. It is a variable so tests can make it deterministic.
var VardiffJitter = func(interval time.Duration) time.Duration {
	return time.Duration(mathrand.Int63n(int64(interval)))
}

// RunVardiffLoop evaluates vardiff for this session once per retarget
// interval, after an initial jittered delay, until ctx is cancelled.
func (s *SessionCore[J]) RunVardiffLoop(ctx context.Context) {
	interval := s.hooks.Vardiff().RetargetInterval
	if interval <= 0 {
		interval = leaflib.DefaultVardiffConfig().RetargetInterval
	}

	select {
	case <-ctx.Done():
		return
	case <-time.After(VardiffJitter(interval)):
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.MaybeRetarget()
		}
	}
}

// Connection-close categories for the connection-errors metric. The
// modes' metrics packages define the same strings.
const (
	ConnErrorIdleTimeout       = "idle-timeout"
	ConnErrorRemoteEOF         = "remote-eof"
	ConnErrorProtocolError     = "protocol-error"
	ConnErrorHTTPRequestProbe  = "http-request-probe"
	ConnErrorPushQueueOverflow = "push-queue-overflow"
	ConnErrorOther             = "other"
)

// ClassifyCloseError maps the reason a session's read loop ended to a
// connection-errors metric category. The connection's own recorded close
// reason wins over the scanner error, which is only what the read
// happened to see.
func ClassifyCloseError(err error, mc *leaflib.ManagedConnection) string {
	if mc != nil {
		switch mc.CloseReason() {
		case leaflib.CloseReasonIdleTimeout:
			return ConnErrorIdleTimeout
		case leaflib.CloseReasonPushQueueOverflow:
			return ConnErrorPushQueueOverflow
		}
	}
	if err == nil {
		return ConnErrorRemoteEOF
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return ConnErrorIdleTimeout
	}
	if errors.Is(err, bufio.ErrTooLong) {
		return ConnErrorProtocolError
	}
	return ConnErrorOther
}
