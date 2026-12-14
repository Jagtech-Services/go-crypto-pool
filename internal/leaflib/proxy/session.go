// Copyright and license: see repository LICENSE (MIT).
package proxy

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/addressflags"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/proxy/metrics"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/stratum"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

type ShareValidator interface {
	ValidateBlobSeedResult(ctx context.Context, blob, seed []byte, resultHex string) (bool, error)
}

// UpstreamSubmitter is the real "forward a genuine block-level find
// upstream" dependency, implemented by UpstreamClient.SubmitShare
// against the real upstream pool. Defined as an interface so
// server_test.go's "below block target -> local only, no upstream
// call" test can assert a mock is NEVER invoked, without needing a
// real pool connection for every test run.
type UpstreamSubmitter interface {
	SubmitShare(ctx context.Context, jobID, nonceHex, resultHex string, workerNonce, poolNonce uint32) (bool, error)
}

type Session struct {
	// SessionCore is the state and behaviour shared by every leaf mode
	// (connection, identity, difficulty, issued jobs, push bookkeeping).
	stratum.SessionCore[*Job]

	server *Server

	Port string

	// jobCacheMu/cachedJob back currentJob's per-session job-caching
	// discipline -- see that method's doc comment for the exact rule.
	// Deliberately a SEPARATE lock from jobs' own internal mutex
	// (leaflib.JobHistory): a cache hit under currentJob's own
	// critical section must not need to also take jobs' lock (which
	// recordJob/ownJob already serialize independently through it),
	// and vice versa -- keeping these independent avoids any
	// lock-ordering coupling between the two mechanisms.
	jobCacheMu sync.Mutex
	cachedJob  *Job
}

func (s *Session) currentJob(difficulty uint64) (*Job, error) {
	s.jobCacheMu.Lock()
	defer s.jobCacheMu.Unlock()

	route := RoutePrimary
	if s.cachedJob != nil {
		route = s.cachedJob.Route
	}
	tmpl := s.server.jobs.currentTemplateForRoute(route)
	if tmpl != nil && tmpl.JobID != "" && s.cachedJob != nil &&
		s.cachedJob.UpstreamJobID == tmpl.JobID && s.cachedJob.TemplateGeneration == tmpl.Generation &&
		s.cachedJob.StaticDifficulty == difficulty {
		return s.cachedJob, nil
	}

	job, err := s.server.jobs.NextJob(difficulty)
	if err != nil {
		return nil, err
	}
	s.cachedJob = job
	return job, nil
}

const defaultProxySessionJobHistorySize = 8

const maxProxyLoginLen = 512

func newSession(mc *leaflib.ManagedConnection, server *Server, startingDifficulty uint64, port string) *Session {
	id, err := newRandomHexID()
	if err != nil {
		id = "0000000000000000"
	}
	s := &Session{server: server, Port: port}
	s.Init(mc, id, startingDifficulty, defaultProxySessionJobHistorySize, server.InvalidShareGuardConfig)
	s.bind()

	return s
}

// bind plugs this mode's handlers and server settings into the shared
// session core. newSession calls it; a test that builds a Session by hand
// and then drives it through the core must call it too.
func (s *Session) bind() {
	s.Bind(stratum.Hooks[*Job]{
		AdjustLoginDifficulty:      s.adjustLoginDifficulty,
		RejectHTTPRequests:         true,
		Logf:                       func(format string, args ...any) { s.server.debugLogger.Logf(1, format, args...) },
		Mode:                       "proxy",
		Logger:                     s.server.logger,
		LegacyWire:                 func() bool { return false },
		MinUnsolicitedPushInterval: s.server.MinUnsolicitedPushInterval,
		Vardiff:                    func() leaflib.VardiffConfig { return s.server.vardiff },
		Debugf:                     func(format string, args ...any) { s.server.debugLogger.Debugf(format, args...) },
		RecordConnectionError:      s.server.recordConnectionError,
		RecordLoginRejection:       s.recordLoginRejection,
		RecordRelogin:              s.server.recordRelogin,
		AddressFlags:               func() *addressflags.Cache { return s.server.AddressFlags },
		OnRelogin:                  s.onRelogin,
		RejectShare:                s.rejectShare,
		JobMaxAge:                  func() time.Duration { return s.server.jobMaxAge },
		HandleLogin:                s.handleLogin,
		HandleGetJob:               s.handleGetJob,
		HandleSubmit:               s.handleSubmit,
		JobPayload:                 func(job *Job) any { return s.jobPayload(job) },
		JobFor:                     func(_ context.Context, d uint64) (*Job, error) { return s.currentJob(d) },
		Restamp:                    s.currentJob,
	})
}

func (s *Session) handleLogin(req Request) {
	login, ok := s.DecodeLogin(req)
	if !ok {
		return
	}

	// The proxy does not validate the address (the upstream pool does),
	// so the login string is bounded here before it becomes session
	// state, a metric label or stats-page content.
	if len(login.Login) > maxProxyLoginLen {
		s.server.debugLogger.Logf(1, "proxy: rejecting login with an oversized login string (%d bytes, max %d) from session %s", len(login.Login), maxProxyLoginLen, s.SessionID)
		s.server.recordLoginRejection(metrics.LoginRejectionReasonOversizedLogin)
		s.WriteGeneralResponse(req.ID, "invalid address provided: too long", "")
		return
	}

	loginFields, err := stratum.ParseLoginFields(poolpb.Algo_ALGO_RXM, login.Login, login.Agent, s.CurrentDifficulty.Load(), s.server.vardiff.MinDifficulty, s.server.vardiff.MaxDifficulty)
	if err != nil {
		s.WriteGeneralResponse(req.ID, err.Error(), "")
		return
	}
	if loginFields.Address == "" {
		s.WriteGeneralResponse(req.ID, "invalid address provided, please use a valid address", "")
		return
	}

	if !s.AdmitLogin(req, stratum.Admission{Address: loginFields.Address, Worker: stratum.WorkerName(login, loginFields), Agent: login.Agent, Fields: loginFields}) {
		return
	}

	_, err = s.DeliverJob(context.Background(), stratum.DeliverRequested, func(job *Job) {
		s.WriteJSON(LoginResponse{
			ID:      req.ID,
			JsonRPC: "2.0",
			Result:  LoginResult{ID: s.SessionID, Job: s.jobPayload(job), Status: "OK"},
			Status:  "OK",
		})
	})
	if err != nil {
		s.server.logger.Printf("proxy: failed to get job for session %s: %v", s.SessionID, err)
		s.server.recordLoginRejection(metrics.LoginRejectionReasonNoJobTemplate)
		s.WriteGeneralResponse(req.ID, "no job template available yet, retry shortly", "")
	}
}

func (s *Session) handleGetJob(req Request) {
	if !s.LoggedIn.Load() {
		s.WriteGeneralResponse(req.ID, "login required before getjob", "")
		return
	}
	if _, err := s.DeliverJob(context.Background(), stratum.DeliverRequested, nil); err != nil {
		s.server.logger.Printf("proxy: failed to get job for session %s: %v", s.SessionID, err)
		s.WriteGeneralResponse(req.ID, "no job template available yet, retry shortly", "")
	}
}

func (s *Session) handleSubmit(req Request) {
	start := time.Now()
	result := metrics.ResultRejected
	finishSubmitEntered := false
	defer func() {
		if !finishSubmitEntered {
			s.server.recordSubmitProcessing(result, time.Since(start).Seconds())
		}
	}()

	submit, job, ok := s.BeginSubmit(req)
	if !ok {
		return
	}

	// A job issued before the upstream connection last reconnected
	// cannot be submitted to the new connection.
	if gs, ok := s.server.upstreamForRoute(job.Route).(UpstreamGenerationSource); ok {
		if current := gs.CurrentGeneration(); job.TemplateGeneration < current {
			s.writeShareResponse(req.ID, false, fmt.Sprintf("job's upstream template generation is stale (this leaf's upstream connection has reconnected since this job was issued) -- job_id %s", submit.JobID))
			return
		}
	}

	// Real Monero-family submit nonce convention: 8 hex chars = 4
	// raw bytes (proxy.js's `nonceCheck = /^[0-9a-f]{8}$/`) — NOT the
	// 8-byte/16-hex-char convention this codebase's SHA3X/C29 leaf-
	// solo uses.
	nonceHex := strings.ToLower(submit.Nonce)
	if len(nonceHex) != 8 {
		s.writeShareResponse(req.ID, false, "nonce must be 4 bytes, hex-encoded (8 hex characters)")
		return
	}
	nonceBytes, err := hex.DecodeString(nonceHex)
	if err != nil {
		s.writeShareResponse(req.ID, false, "nonce is not valid hex")
		return
	}
	nonce := binary.BigEndian.Uint32(nonceBytes)

	if !job.MarkNonceUsed(nonce) {
		s.writeShareResponse(req.ID, false, fmt.Sprintf("duplicate nonce: %s", nonceHex))
		return
	}

	fullBlob, err := writeMinerNonce(job.Blob, nonce)
	if err != nil {
		s.writeShareResponse(req.ID, false, fmt.Sprintf("could not locate nonce field in template: %v", err))
		return
	}

	// Cheap difficulty DERIVATION from the miner's already-received,
	// UNVERIFIED claimed hash — no RandomX call required at all, and
	// what determines whether the expensive real verification below
	// is even worth running (see this function's own doc comment,
	// steps 7-9, and randomx_puregolang.go's documented contract).
	claimedHash, err := hex.DecodeString(submit.Result)
	if err != nil {
		s.writeShareResponse(req.ID, false, "claimed result is not valid hex")
		return
	}
	diff, err := littleEndianDifficulty(claimedHash)
	if err != nil {
		s.writeShareResponse(req.ID, false, fmt.Sprintf("difficulty derivation error: %v", err))
		return
	}

	if diff < job.StaticDifficulty {
		// Below the session's OWN requested/configured difficulty:
		// reject on that basis alone, with NO RandomX call spent
		// verifying a share that would be rejected regardless of
		// whether the underlying PoW is even valid.
		s.writeShareResponse(req.ID, false, "share does not meet configured difficulty")
		return
	}

	if job.UpstreamShareDiff == 0 || diff < job.UpstreamShareDiff {
		s.ShareCount.Add(1)
		s.HashesAccumulated.Add(job.StaticDifficulty)

		s.server.recordShareDecision(false)
		// This path never enters finishSubmit (see this block's own
		// doc comment above: below-upstream-share-diff claims skip
		// the real RandomX re-validation entirely) -- override the
		// top-level defer's default rejected result so this genuine
		// accept is recorded correctly on SubmitProcessingSeconds.
		result = metrics.ResultAccepted
		s.writeShareResponse(req.ID, true, "")
		return
	}

	finishSubmit := func() {
		submitResult := metrics.ResultRejected
		defer func() {
			s.server.recordSubmitProcessing(submitResult, time.Since(start).Seconds())
		}()

		// SubmitValidationSeconds: real wall-clock time inside this
		// ValidateBlobSeedResult call specifically -- see that
		// metric's own doc comment (unlabeled: leaf-proxy has no
		// per-job algo dimension at all, unlike solo/direct's
		// identically-named, algo-labeled metric). Always observed
		// here -- unlike solo/direct, leaf-proxy has no
		// trusted-miner-skip branch to exclude; every finishSubmit
		// invocation reaches this real validator call.
		validateStart := time.Now()
		valid, err := s.server.validator.ValidateBlobSeedResult(context.Background(), fullBlob, job.SeedHash, submit.Result)
		s.server.recordSubmitValidation(time.Since(validateStart).Seconds())
		s.server.debugLogger.Debugf("proxy: validation attempt: session=%s job_id=%s valid=%v err=%v", s.SessionID, job.ID, valid, err)
		if err != nil {
			s.writeShareResponse(req.ID, false, fmt.Sprintf("validation error: %v", err))
			return
		}
		if !valid {
			disconnect := s.InvalidShareGuard.RecordOutcome(false)
			s.writeShareResponse(req.ID, false, "share is not a cryptographically valid RandomX proof for this job")
			if disconnect {
				s.server.logger.Printf("proxy: disconnecting session %s (address %s): exceeded consecutive invalid-share threshold", s.SessionID, s.Identity().Address)
				s.MC.Close("exceeded consecutive invalid-share threshold")
			}
			return
		}
		s.InvalidShareGuard.RecordOutcome(true)

		// Real, cryptographically re-validated genuine upstream-forward
		// candidate: local credit (this is the vardiff accept-history
		// signal too — same shape as leaf-solo's
		// s.hashesAccumulated.Add(job.StaticDifficulty)), then forward it
		// upstream for real, via the real pool submit RPC -- still on
		// this same worker goroutine, off the read loop, so it can
		// never get lost or reordered relative to validation itself.
		s.ShareCount.Add(1)
		s.HashesAccumulated.Add(job.StaticDifficulty)

		s.server.recordShareDecision(true)

		submitter := s.server.upstreamForRoute(job.Route)
		if gs, ok := submitter.(UpstreamGenerationSource); ok {
			if current := gs.CurrentGeneration(); job.TemplateGeneration < current {
				s.writeShareResponse(req.ID, false, fmt.Sprintf("job's upstream template generation went stale while queued for validation (this leaf's upstream connection reconnected) -- job_id %s", submit.JobID))
				return
			}
		}

		accepted, err := submitter.SubmitShare(context.Background(), job.UpstreamJobID, nonceHex, submit.Result, job.WorkerNonce, job.PoolNonce)
		s.server.debugLogger.Debugf("proxy: upstream forward: session=%s upstream_job_id=%s nonce=%s result=%s worker_nonce=%v pool_nonce=%v -> accepted=%v err=%v", s.SessionID, job.UpstreamJobID, nonceHex, submit.Result, job.WorkerNonce, job.PoolNonce, accepted, err)
		if err != nil {
			s.server.logger.Printf("proxy: upstream submit failed for session %s (job %s, height %d): %v", s.SessionID, job.ID, job.Height, err)
			s.server.recordBlock(false)
			s.writeShareResponse(req.ID, false, fmt.Sprintf("upstream submit failed: %v", err))
			return
		}

		s.BlockCount.Add(1)
		s.server.logger.Printf("proxy: share forwarded upstream by session %s (address %s) at height %d, upstream job %s, diff %d, accepted=%v", s.SessionID, s.Identity().Address, job.Height, job.UpstreamJobID, diff, accepted)
		s.server.recordBlock(true)
		submitResult = metrics.ResultAccepted
		s.writeShareResponse(req.ID, true, "")
	}

	if ok := s.server.randomxPool.TrySubmit(finishSubmit); !ok {
		s.writeShareResponse(req.ID, false, "validation pool is saturated or shutting down, please retry")
	} else {
		// finishSubmit was genuinely accepted by the pool and WILL
		// run (on one of its worker goroutines) -- it owns recording
		// SubmitProcessingSeconds itself once it actually completes
		// (see finishSubmit's own doc comment); suppress this
		// method's own top-level fallback defer so this submit is
		// never double-counted.
		finishSubmitEntered = true
	}
}

func (s *Session) writeShareResponse(id int, accepted bool, errMsg string) {
	s.server.recordShare(accepted)
	s.server.debugLogger.Debugf("proxy: submit result: session=%s accepted=%v reason=%q", s.SessionID, accepted, errMsg)
	leaflib.WriteShareResponse(s.WriteShareJSON, false, id, accepted, errMsg)
}

func (s *Session) jobPayload(job *Job) JobPayload {
	s.RecordJob(job)
	payload := JobPayload{
		Algo:   "rx/0",
		Blob:   hex.EncodeToString(job.Blob),
		Height: job.Height,
		JobID:  job.ID,
		Target: leaflib.DiffToTargetHex(job.StaticDifficulty),
	}
	if len(job.SeedHash) > 0 {
		payload.SeedHash = hex.EncodeToString(job.SeedHash)
	}

	agent := s.Identity().Agent
	if stratum.IsXNPProxyAgent(agent) {
		difficulty := job.StaticDifficulty
		targetDiff := difficulty
		targetDiffHex := payload.Target
		payload.Difficulty = &difficulty
		payload.TargetDiff = &targetDiff
		payload.TargetDiffHex = &targetDiffHex
	}

	return payload
}

// onRelogin discards the job cached for the previous identity, so the
// new identity is issued a job with no used nonces.
func (s *Session) onRelogin() {
	s.jobCacheMu.Lock()
	s.cachedJob = nil
	s.jobCacheMu.Unlock()
}

// recordLoginRejection counts a rejected login; a ban is also counted
// in the ban-rejections metric.
func (s *Session) recordLoginRejection(reason string) {
	if reason == stratum.LoginRejectBanned {
		s.server.recordBanRejection(metrics.BanRejectionPhaseLogin)
	}
	s.server.recordLoginRejection(reason)
}

// rejectShare sends a share rejection. The proxy does not count
// rejections by reason; a ban is counted in the ban-rejections metric.
func (s *Session) rejectShare(id int, reason, msg string) {
	if reason == stratum.RejectBannedAddress {
		s.server.recordBanRejection(metrics.BanRejectionPhaseSubmit)
	}
	s.writeShareResponse(id, false, msg)
}

// adjustLoginDifficulty preserves the proxy port floor and upstream cap.
func (s *Session) adjustLoginDifficulty(startDiff uint64) uint64 {
	if global := s.server.vardiff.MinDifficulty; global > startDiff {
		startDiff = global
	}

	if s.server.poolDiffCapEnabled {
		if poolTargetDiff, ok := s.server.jobs.currentTargetDiffForRoute(RoutePrimary); ok && poolTargetDiff > 0 && startDiff > poolTargetDiff {
			startDiff = poolTargetDiff
		}
	}

	return startDiff
}
