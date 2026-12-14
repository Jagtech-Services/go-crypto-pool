// Copyright and license: see repository LICENSE (MIT).
package direct

import (
	"context"
	"encoding/binary"

	"fmt"

	"strings"
	"sync/atomic"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/addressflags"
	directmetrics "github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/direct/metrics"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/jobs"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/relay"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/stratum"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/validator"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

const (
	c29SubmitEdgeBits  = jobs.C29SubmitEdgeBits
	c29SubmitCycleSize = jobs.C29SubmitCycleSize
)

const defaultSessionJobHistorySize = 8

const freshJobOnStaleSubmitMinInterval = 10 * time.Second

type Session struct {
	// SessionCore is the state and behaviour shared by every leaf mode
	// (connection, identity, difficulty, issued jobs, push bookkeeping).
	stratum.SessionCore[*jobs.Job]

	server *Server

	xn atomic.Value // string

	jobKey atomic.Value // string

	// trust is nil unless server.trustConfig.Enabled at newSession
	// time — see stratum.MinerTrust and solo/trust.go's doc comment.
	trust *stratum.MinerTrust

	lastFreshJobPushUnixNano     atomic.Int64
	pushFreshJobOnStaleSubmitNow func() time.Time
}

func (s *Session) XN() string {
	xn, _ := s.xn.Load().(string)
	return xn
}

func (s *Session) JobKey() string {
	key, _ := s.jobKey.Load().(string)
	return key
}

func (s *Session) sharePaymentID() *string {
	pid := s.Identity().PaymentID
	if pid == "" {
		return nil
	}
	return &pid
}

var newSessionXN = func() (string, error) {
	return leaflib.NewSessionXN()
}

func newSession(mc *leaflib.ManagedConnection, server *Server, startingDifficulty uint64) *Session {
	id, _ := leaflib.NewRandomHexID()
	xn, err := newSessionXN()
	if err != nil {
		xn = "0000"
		server.logger.Printf("direct: failed to generate session xn, falling back to %q: %v", xn, err)
	}
	s := &Session{server: server}
	s.Init(mc, id, startingDifficulty, defaultSessionJobHistorySize, server.InvalidShareGuardConfig)
	s.bind()
	s.xn.Store(xn)
	// The job-cache identity this session's *Job is looked up under --
	// deliberately NOT s.xn; mirrors solo.newSession exactly (see the
	// jobKey field's doc comment and leaflib.NewJobCacheKey).
	s.jobKey.Store(leaflib.NewJobCacheKey(id))

	if server.trustConfig.Enabled {
		s.trust = stratum.NewMinerTrust(server.trustConfig)
	}
	return s
}

// bind plugs this mode's handlers and server settings into the shared
// session core. newSession calls it; a test that builds a Session by hand
// and then drives it through the core must call it too.
func (s *Session) bind() {
	s.Bind(stratum.Hooks[*jobs.Job]{
		GenericProxyVardiff:        true,
		RejectHTTPRequests:         true,
		Mode:                       "direct",
		Logger:                     s.server.logger,
		LegacyWire:                 func() bool { return leaflib.IsLegacyWireAlgo(s.server.algo) },
		MinUnsolicitedPushInterval: s.server.MinUnsolicitedPushInterval,
		Vardiff:                    func() leaflib.VardiffConfig { return s.server.vardiff },
		Debugf:                     func(format string, args ...any) { s.server.debugLogger.Debugf(format, args...) },
		LogLabel:                   func() string { return "xn " + s.XN() },
		RecordConnectionError:      s.server.recordConnectionError,
		RecordLoginRejection:       s.server.recordLoginRejection,
		RecordRelogin:              s.server.recordRelogin,
		AddressFlags:               func() *addressflags.Cache { return s.server.AddressFlags },
		OnRelogin:                  s.onRelogin,
		RejectShare:                s.rejectShare,
		JobMaxAge:                  func() time.Duration { return s.server.jobManager.JobMaxAge() },
		OnStaleSubmit:              s.pushFreshJobOnStaleSubmit,
		HandleLogin:                s.handleLogin,
		HandleGetJob:               s.handleGetJob,
		HandleSubmit:               s.handleSubmit,
		JobPayload:                 func(job *jobs.Job) any { return s.jobPayload(job) },
		JobFor: func(ctx context.Context, d uint64) (*jobs.Job, error) {
			return s.server.jobManager.JobForSessionAtDifficulty(ctx, s.JobKey(), d)
		},
		Restamp: func(d uint64) (*jobs.Job, error) {
			return s.server.jobManager.RestampDifficulty(context.Background(), s.JobKey(), d)
		},
	})
}

func (s *Session) handleLogin(req stratum.Request) {
	login, ok := s.DecodeLogin(req)
	if !ok {
		return
	}

	loginFields, err := stratum.ParseLoginFields(s.server.algo, login.Login, login.Agent, s.CurrentDifficulty.Load(), s.server.vardiff.MinDifficulty, s.server.vardiff.MaxDifficulty)
	if err != nil {
		s.WriteGeneralResponse(req.ID, err.Error(), "")
		return
	}
	if err := jobs.ValidateAddressForAlgo(s.server.algo, loginFields.Address); err != nil {
		s.server.recordLoginRejection(directmetrics.LoginRejectionReasonInvalidAddressFormat)
		s.WriteGeneralResponse(req.ID, err.Error(), "")
		return
	}

	if !s.AdmitLogin(req, stratum.Admission{
		Address: loginFields.Address,
		Worker:  stratum.WorkerName(login, loginFields),
		Agent:   login.Agent,
		Fields:  loginFields,
	}) {
		return
	}

	// The job fetch can block on the node, so it runs on the job-fetch
	// pool instead of this session's read loop; the reply goes out from
	// there.
	if ok := s.server.jobFetchPool.TrySubmit(func() { s.fetchAndDeliverLoginJob(req.ID) }); !ok {
		s.WriteGeneralResponse(req.ID, "job fetch pool is saturated or shutting down, please retry", "")
	}
}

// fetchAndDeliverLoginJob runs ON s.server.jobFetchPool's own worker
// goroutine (see handleLogin's dispatch above), NEVER on Session.Run's
// own read-loop goroutine. The actual JobForSessionAtDifficulty call and
// the response it produces are otherwise UNCHANGED from handleLogin's
// pre-fix inline body -- this is a pure "move this code onto a
// different goroutine via TrySubmit" refactor, not a logic rewrite.
func (s *Session) fetchAndDeliverLoginJob(reqID int) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := s.DeliverJob(ctx, stratum.DeliverRequested, func(job *jobs.Job) {
		s.WriteJSONAsync(stratum.LoginResponse{
			ID: reqID, JsonRPC: "2.0",
			Result: stratum.LoginResult{ID: s.SessionID, Job: s.jobPayload(job), Status: "OK"},
			Status: "OK",
		})
	})
	if err != nil {
		s.server.logger.Printf("direct: failed to get job for session %s (job_key %s): %v", s.SessionID, s.JobKey(), err)
		s.server.recordLoginRejection(directmetrics.LoginRejectionReasonNoJobTemplate)
		s.writeGeneralResponseAsync(reqID, "no job template available yet, retry shortly", "")
	}
}

// handleGetJob's job-template fetch is dispatched off Session.Run's
// own read-loop goroutine exactly like handleLogin's above -- see that
// method's doc comment and Server.jobFetchPool's doc comment
// (server.go) for the full root-cause explanation and
// fetchAndDeliverGetJob for the dispatched closure.
func (s *Session) handleGetJob(req stratum.Request) {
	if !s.LoggedIn.Load() {
		s.WriteGeneralResponse(req.ID, "login required before getjob", "")
		return
	}
	if ok := s.server.jobFetchPool.TrySubmit(func() { s.fetchAndDeliverGetJob(req.ID) }); !ok {
		s.WriteGeneralResponse(req.ID, "job fetch pool is saturated or shutting down, please retry", "")
	}
}

// fetchAndDeliverGetJob mirrors fetchAndDeliverLoginJob exactly (see
// that method's doc comment) -- runs ON s.server.jobFetchPool's own
// worker goroutine, never on Session.Run's read-loop goroutine.
func (s *Session) fetchAndDeliverGetJob(reqID int) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := s.DeliverJob(ctx, stratum.DeliverRequested, nil); err != nil {
		s.server.logger.Printf("direct: failed to get job for session %s (job_key %s): %v", s.SessionID, s.JobKey(), err)
		s.writeGeneralResponseAsync(reqID, "no job template available yet, retry shortly", "")
	}
}

func (s *Session) pushFreshJobOnStaleSubmit() {
	now := time.Now
	if s.pushFreshJobOnStaleSubmitNow != nil {
		now = s.pushFreshJobOnStaleSubmitNow
	}
	nowNanos := now().UnixNano()
	if last := s.lastFreshJobPushUnixNano.Load(); nowNanos-last < int64(freshJobOnStaleSubmitMinInterval) {
		return
	} else if !s.lastFreshJobPushUnixNano.CompareAndSwap(last, nowNanos) {
		return
	}

	if ok := s.server.jobFetchPool.TrySubmit(func() { s.fetchAndPushFreshJobOnStaleSubmit() }); !ok {
		s.server.logger.Printf("direct: job fetch pool saturated or shutting down, could not push fresh job to session %s after a stale-job-class submit rejection", s.SessionID)
	}
}

func (s *Session) fetchAndPushFreshJobOnStaleSubmit() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// RACE FIX: see Session.pushMu's own doc comment -- the
	// fetch -> alreadyDelivered check -> push sequence here must be
	// serialized against MaybeRetarget/invalidateAndRepushJobs/
	// fetchAndDeliverLoginJob/fetchAndDeliverGetJob's own identical
	// critical sections for THIS session, otherwise alreadyDelivered
	// below can pass concurrently with one of those and this session
	// gets handed two job pushes in quick succession.
	if _, err := s.DeliverJob(ctx, stratum.DeliverRefresh, nil); err != nil {
		s.server.logger.Printf("direct: failed to fetch fresh job for session %s (job_key %s) after a stale-job-class submit rejection: %v", s.SessionID, s.JobKey(), err)
	}
}

func (s *Session) handleSubmit(req stratum.Request) {
	start := time.Now()
	result := directmetrics.ResultRejected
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

	nonceBytes, reason, msg := stratum.DecodeSubmitNonce(job.Algo, submit.Nonce, s.XN())
	if reason != "" {
		s.rejectShare(req.ID, reason, msg)
		return
	}
	var (
		nonce uint64
		share *poolpb.Share
	)
	switch job.Algo {
	case poolpb.Algo_ALGO_RXM, poolpb.Algo_ALGO_XMR, poolpb.Algo_ALGO_ARQ, poolpb.Algo_ALGO_XEQ,
		poolpb.Algo_ALGO_GRFT, poolpb.Algo_ALGO_SFX, poolpb.Algo_ALGO_ZEPH, poolpb.Algo_ALGO_SAL:
		nonce = uint64(binary.LittleEndian.Uint32(nonceBytes[:4]))
		if submit.Result == "" {
			s.rejectShare(req.ID, directmetrics.RejectionReasonMissingClaimedResult, "monero (rxm) submit requires a claimed result hash in \"result\"")
			return
		}
		var (
			blob    []byte
			blobErr error
		)
		if submit.WorkerNonce != nil && submit.PoolNonce != nil {
			blob, blobErr = jobs.MoneroHashingBlobForXNPSubmit(job, nonce, *submit.WorkerNonce, *submit.PoolNonce)
		} else {
			blob, blobErr = jobs.MoneroHashingBlobForSubmit(job, nonce)
		}
		if blobErr != nil {
			s.rejectShare(req.ID, directmetrics.RejectionReasonInternalError, fmt.Sprintf("failed to build monero randomx verification blob: %v", blobErr))
			return
		}
		share = &poolpb.Share{
			Algo: job.Algo, Network: s.server.network, PoolType: s.server.poolType, PoolId: s.server.poolID,
			// BlockDiff/Shares/Timestamp are DELIBERATELY unchanged here
			// (see the bug-fix note on NetworkDiff just below and on
			// legacytransport.buildLegacyShare's Timestamp conversion) --
			// internal/backend/db's address-difficulty-floor enforcement
			// (checkAddressFlags) and last-share bookkeeping both rely on
			// BlockDiff/Timestamp keeping their EXISTING, real semantics
			// (share weight in seconds) for the normal (non-legacy)
			// backend path.
			BlockDiff: leaflib.SafeInt64(job.StaticDifficulty), Shares: leaflib.SafeInt64(job.StaticDifficulty), BlockHeight: int64(job.Height),
			// NetworkDiff carries the REAL network/block target
			// difficulty (see poolpb.Share.network_diff's doc comment)
			// -- populated additively alongside BlockDiff so the legacy
			// wire path (legacytransport.buildLegacyShare) can send the
			// genuine network difficulty the real legacy backend expects
			// on its own Share.block_diff field, without disturbing
			// BlockDiff's existing normal-path meaning above.
			NetworkDiff:    leaflib.SafeInt64(job.NetworkTargetDifficulty),
			PaymentAddress: s.Identity().Address, Identifier: s.Identity().Worker, PaymentId: s.sharePaymentID(),
			Timestamp: time.Now().Unix(),
			RawProof: &poolpb.Share_RandomxProof{RandomxProof: &poolpb.RandomXProof{
				Blob: blob, SeedHash: job.VmKey, ResultHex: submit.Result,
			}},
		}
	case poolpb.Algo_ALGO_C29:
		if len(submit.POW) != c29SubmitCycleSize {
			s.rejectShare(req.ID, directmetrics.RejectionReasonInvalidPowShape, fmt.Sprintf("pow must carry exactly %d edges for a C29 cycle, got %d", c29SubmitCycleSize, len(submit.POW)))
			return
		}
		nonce = binary.BigEndian.Uint64(nonceBytes)
		share = &poolpb.Share{
			Algo: poolpb.Algo_ALGO_C29, Network: s.server.network, PoolType: s.server.poolType, PoolId: s.server.poolID,
			BlockDiff: leaflib.SafeInt64(job.StaticDifficulty), Shares: leaflib.SafeInt64(job.StaticDifficulty), BlockHeight: int64(job.Height),
			NetworkDiff:    leaflib.SafeInt64(job.NetworkTargetDifficulty),
			PaymentAddress: s.Identity().Address, Identifier: s.Identity().Worker, PaymentId: s.sharePaymentID(),
			Timestamp: time.Now().Unix(),
			RawProof: &poolpb.Share_C29Proof{C29Proof: &poolpb.C29Proof{
				EdgeBits: c29SubmitEdgeBits, Cycle: submit.POW, Header: job.Header, Nonce: nonce,
			}},
		}
	case poolpb.Algo_ALGO_RXT:
		if len(nonceBytes) == 4 {
			nonce = uint64(binary.BigEndian.Uint32(nonceBytes))
		} else {
			nonce = binary.BigEndian.Uint64(nonceBytes)
		}
		if submit.Result == "" {
			s.rejectShare(req.ID, directmetrics.RejectionReasonMissingClaimedResult, "rxt submit requires a claimed result hash in \"result\"")
			return
		}
		var powData []byte
		if pd := jobs.TariPowDataFromJob(job); pd != nil {
			powData = pd
		}
		blob := leaflib.CreateTariMiningBlob(job.Header, nonce, leaflib.RXTPowAlgoByte, powData)
		share = &poolpb.Share{
			Algo: poolpb.Algo_ALGO_RXT, Network: s.server.network, PoolType: s.server.poolType, PoolId: s.server.poolID,
			BlockDiff: leaflib.SafeInt64(job.StaticDifficulty), Shares: leaflib.SafeInt64(job.StaticDifficulty), BlockHeight: int64(job.Height),
			NetworkDiff:    leaflib.SafeInt64(job.NetworkTargetDifficulty),
			PaymentAddress: s.Identity().Address, Identifier: s.Identity().Worker, PaymentId: s.sharePaymentID(),
			Timestamp: time.Now().Unix(),
			RawProof: &poolpb.Share_RandomxProof{RandomxProof: &poolpb.RandomXProof{
				Blob: blob, SeedHash: job.VmKey, ResultHex: submit.Result,
			}},
		}
	default:
		nonce = binary.LittleEndian.Uint64(nonceBytes)
		share = &poolpb.Share{
			Algo: poolpb.Algo_ALGO_SHA3X, Network: s.server.network, PoolType: s.server.poolType, PoolId: s.server.poolID,
			BlockDiff: leaflib.SafeInt64(job.StaticDifficulty), Shares: leaflib.SafeInt64(job.StaticDifficulty), BlockHeight: int64(job.Height),
			NetworkDiff:    leaflib.SafeInt64(job.NetworkTargetDifficulty),
			PaymentAddress: s.Identity().Address, Identifier: s.Identity().Worker, PaymentId: s.sharePaymentID(),
			Timestamp: time.Now().Unix(),
			RawProof: &poolpb.Share_Sha3XProof{Sha3XProof: &poolpb.SHA3XProof{
				Header: job.Header, Nonce: nonce,
			}},
		}
	}

	if !job.MarkNonceUsed(nonce) {
		s.rejectShare(req.ID, directmetrics.RejectionReasonDuplicateNonce, fmt.Sprintf("duplicate nonce: %s", submit.Nonce))
		s.pushFreshJobOnStaleSubmit()
		return
	}

	finishSubmit := func() {
		submitResult := directmetrics.ResultRejected
		defer func() {
			s.server.recordSubmitProcessing(submitResult, time.Since(start).Seconds())
		}()

		v, err := s.server.validators.Get(job.Algo)
		if err != nil {
			s.rejectShare(req.ID, directmetrics.RejectionReasonInternalError, fmt.Sprintf("no validator configured for this leaf's algo %v: %v", job.Algo, err))
			return
		}

		var valid bool
		skipped := stratum.IsRandomXFamily(job.Algo) && s.trust.ShouldSkipValidation()
		if skipped {
			valid = true
			s.server.debugLogger.Debugf("direct: validation attempt: session=%s job_id=%s algo=%v SKIPPED (trusted-miner validation skip)", s.SessionID, job.ID, job.Algo)
		} else {
			// SubmitValidationSeconds: real wall-clock time inside
			// this v.Validate call specifically, labeled by algo --
			// see that metric's own doc comment. Deliberately NOT
			// observed for the trusted-miner skip branch above (it
			// genuinely does zero validation work -- a near-zero
			// sample there would be misleading noise, not a real
			// signal).
			validateStart := time.Now()
			valid, err = v.Validate(context.Background(), share)
			s.server.recordSubmitValidation(leaflib.AlgoMetricLabel(job.Algo), time.Since(validateStart).Seconds())
			s.server.debugLogger.Debugf("direct: validation attempt: session=%s job_id=%s algo=%v valid=%v err=%v", s.SessionID, job.ID, job.Algo, valid, err)
			if err != nil && err != validator.ErrWrongProofType {
				s.rejectShare(req.ID, directmetrics.RejectionReasonInternalError, fmt.Sprintf("validation error: %v", err))
				return
			}
		}
		if !valid {
			disconnect := false
			if stratum.IsRandomXFamily(job.Algo) {
				s.trust.RecordOutcome(false)
				s.server.recordShareClassification(directmetrics.ClassificationInvalid)
				disconnect = s.InvalidShareGuard.RecordOutcome(false)
			}
			s.rejectShare(req.ID, directmetrics.RejectionReasonClaimedDifficultyOrCryptoInvalid, "share does not meet configured difficulty or is cryptographically invalid")
			if disconnect {
				s.server.logger.Printf("direct: disconnecting session %s (address %s): exceeded consecutive invalid-share threshold", s.SessionID, s.Identity().Address)
				s.MC.Close("exceeded consecutive invalid-share threshold")
			}
			return
		}

		s.ShareCount.Add(1)

		diff, candidate, err := s.server.node.BuildCandidateBlock(job, nonce, jobs.SubmitProof{Cycle: submit.POW, ResultHex: submit.Result, WorkerNonce: submit.WorkerNonce, PoolNonce: submit.PoolNonce})
		if err != nil {
			s.rejectShare(req.ID, directmetrics.RejectionReasonInternalError, fmt.Sprintf("difficulty derivation error: %v", err))
			return
		}

		if stratum.IsRandomXFamily(job.Algo) && diff < job.StaticDifficulty {
			disconnect := s.InvalidShareGuard.RecordOutcome(false)
			s.trust.RecordOutcome(false)
			s.server.recordShareClassification(directmetrics.ClassificationInvalid)
			s.rejectShare(req.ID, directmetrics.RejectionReasonDifficultyFloorMiss, "share does not meet the job's configured difficulty")
			s.pushFreshJobOnStaleSubmit()
			if disconnect {
				s.server.logger.Printf("direct: disconnecting session %s (address %s): exceeded consecutive invalid-share threshold", s.SessionID, s.Identity().Address)
				s.MC.Close("exceeded consecutive invalid-share threshold")
			}
			return
		}
		if stratum.IsRandomXFamily(job.Algo) {
			s.trust.RecordOutcome(true)
			s.InvalidShareGuard.RecordOutcome(true)
			if skipped {
				s.server.recordShareClassification(directmetrics.ClassificationTrusted)
			} else {
				s.server.recordShareClassification(directmetrics.ClassificationValidated)
			}
		}

		if job.NetworkTargetDifficulty == 0 || diff < job.NetworkTargetDifficulty {
			if ok := s.server.forwardPool.TrySubmit(func() { s.forwardShare(share) }); !ok {
				s.server.logger.Printf("direct: forward pool saturated or unavailable, dropping share forward to backend for session %s", s.SessionID)
			}
			s.HashesAccumulated.Add(job.StaticDifficulty)

			submitResult = directmetrics.ResultAccepted
			s.writeShareResponse(req.ID, true, "")
			return
		}

		var (
			submitOK           bool
			blockHashHex       string
			skipBackendForward bool
			mergeMineForwards  []mergeMineBlockForward
		)
		switch job.Algo {
		case poolpb.Algo_ALGO_RXM, poolpb.Algo_ALGO_XMR, poolpb.Algo_ALGO_ARQ, poolpb.Algo_ALGO_XEQ,
			poolpb.Algo_ALGO_GRFT, poolpb.Algo_ALGO_SFX, poolpb.Algo_ALGO_ZEPH, poolpb.Algo_ALGO_SAL:
			moneroCandidate, ok := candidate.(*jobs.MoneroCandidate)
			if !ok || moneroCandidate == nil {
				s.rejectShare(req.ID, directmetrics.RejectionReasonInternalError, fmt.Sprintf("internal error: unexpected monero candidate type %T", candidate))
				return
			}
			var (
				realBlockID string
				auxChains   []jobs.AuxChainResult
				submitErr   error
			)
			switch submitter := s.server.node.(type) {
			case jobs.AuxChainSubmitter:
				realBlockID, auxChains, submitErr = submitter.SubmitBlockAuxChains(context.Background(), moneroCandidate)
			case jobs.BlockIDSubmitter:
				realBlockID, submitErr = submitter.SubmitBlockWithID(context.Background(), moneroCandidate)
			default:
				submitErr = s.server.node.SubmitBlock(context.Background(), moneroCandidate)
			}
			if submitErr != nil {
				submitOK = false
				s.server.logger.Printf("direct: monero BLOCK SUBMIT FAILED (single-node; multi-node Monero submit is a known, deferred gap) for session %s (job %s, height %d): %v", s.SessionID, job.ID, job.Height, submitErr)
			} else {
				submitOK = true

				blockHashHex = strings.TrimSpace(realBlockID)
				if blockHashHex == "" {
					var err error
					blockHashHex, err = jobs.ComputeMoneroBlockID(moneroCandidate)
					if err != nil {
						s.server.recordMoneroBlockHashUnresolved()
						s.server.logger.Printf("direct: accepted block at height %d needs reconciliation, missing block ID: %v", job.Height, err)
						skipBackendForward = true
					}
				}

				// For EACH configured merge-mined chain
				// (s.server.mergeMineChains), forward a SEPARATE
				// Block message ONLY when auxChains actually
				// carries a real, non-empty hash for that chain's
				// own AuxChainID -- never fabricate a leg that
				// didn't genuinely clear its own target (mirrors
				// this method's own skipBackendForward convention
				// above for the primary leg's unresolved-hash case).
				mergeMineForwards = matchMergeMineForwards(s.server.mergeMineChains, auxChains)

				if s.server.relay != nil && !skipBackendForward {
					msg := relay.BlockMessage{
						Algo:      s.server.currentAlgoLabel(),
						Network:   networkLabel(s.server.network),
						Height:    job.Height,
						Hash:      blockHashHex,
						BlockData: moneroCandidate.TemplateBlob,
					}
					if err := s.server.relay.Publish(context.Background(), msg); err != nil {
						s.server.logger.Printf("direct: monero relay publish failed (non-fatal, primary submit unaffected): %v", err)
					}
				}
			}
		default:
			block, ok := candidate.(*tari_generated.Block)
			if !ok {
				s.rejectShare(req.ID, directmetrics.RejectionReasonInternalError, fmt.Sprintf("internal error: unexpected candidate type %T", candidate))
				return
			}
			var results []NodeSubmitResult
			results, submitOK, blockHashHex = s.server.submitBlockDirect(context.Background(), block)
			if !submitOK {
				s.HashesAccumulated.Add(job.StaticDifficulty)

				s.server.logger.Printf("direct: BLOCK SUBMIT FAILED at every configured node for session %s (job %s, height %d): %v", s.SessionID, job.ID, job.Height, results)
				s.server.recordBlock(false)
				s.rejectShare(req.ID, directmetrics.RejectionReasonBlockSubmitFailed, fmt.Sprintf("invalid block: rejected/failed at every configured node (%d configured)", len(results)))
				return
			}
		}

		if !submitOK {
			s.HashesAccumulated.Add(job.StaticDifficulty)

			s.server.recordBlock(false)
			s.rejectShare(req.ID, directmetrics.RejectionReasonBlockSubmitFailed, "invalid block: rejected/failed at the configured node")
			return
		}

		s.BlockCount.Add(1)
		s.server.logger.Printf("direct: BLOCK FOUND by session %s (address %s) at height %d, job %s, diff %d, hash=%s", s.SessionID, s.Identity().Address, job.Height, job.ID, diff, blockHashHex)
		s.server.recordBlock(true)
		s.HashesAccumulated.Add(job.StaticDifficulty)

		share.FoundBlock = true
		// Bind the finder to the same Tari hash as the block report before
		// either is queued. The two forwards may arrive in any order.
		if job.Algo == poolpb.Algo_ALGO_RXM {
			for _, mm := range mergeMineForwards {
				if mm.chainName == "TARI" {
					share.TariBlockHash = mm.hashHex
					break
				}
			}
		}
		if ok := s.server.forwardPool.TrySubmit(func() { s.forwardShare(share) }); !ok {
			s.server.logger.Printf("direct: forward pool saturated or unavailable, dropping share forward to backend for session %s", s.SessionID)
		}
		submitResult = directmetrics.ResultAccepted
		s.writeShareResponse(req.ID, true, "")

		if !skipBackendForward {
			if ok := s.server.forwardPool.TrySubmit(func() { s.forwardBlock(share, job, blockHashHex, "") }); !ok {
				s.server.logger.Printf("direct: forward pool saturated or unavailable, dropping block forward to backend for session %s", s.SessionID)
			}
		}

		for _, mm := range mergeMineForwards {
			mm := mm
			if ok := s.server.forwardPool.TrySubmit(func() { s.forwardBlock(share, job, mm.hashHex, mm.chainName) }); !ok {
				s.server.logger.Printf("direct: forward pool saturated or unavailable, dropping merge-mine (%s) block forward to backend for session %s", mm.chainName, s.SessionID)
			}
		}

		go s.server.jobManager.InvalidateAll(jobs.TemplateSourceLocal)
	}

	if stratum.IsRandomXFamily(job.Algo) {
		claimedDiff, err := jobs.ClaimedRandomXFamilyDifficulty(job.Algo, submit.Result)
		if err != nil {
			s.rejectShare(req.ID, directmetrics.RejectionReasonClaimedDifficultyOrCryptoInvalid, "share does not meet configured difficulty or is cryptographically invalid")
			return
		}
		if claimedDiff < job.StaticDifficulty {
			s.rejectShare(req.ID, directmetrics.RejectionReasonDifficultyFloorMiss, "share does not meet the job's configured difficulty")
			s.pushFreshJobOnStaleSubmit()
			return
		}

		if ok := s.server.randomxPool.TrySubmit(finishSubmit); !ok {
			s.rejectShare(req.ID, directmetrics.RejectionReasonPoolSaturated, "validation pool is saturated or shutting down, please retry")
		} else {
			// finishSubmit was genuinely accepted by the pool and
			// WILL run (on one of its worker goroutines) -- it owns
			// recording SubmitProcessingSeconds itself once it
			// actually completes (see finishSubmit's own doc
			// comment); suppress this method's own top-level
			// fallback defer so this submit is never double-counted.
			finishSubmitEntered = true
		}
		return
	}
	finishSubmitEntered = true
	finishSubmit()
}

func acceptedAddresses(results []NodeSubmitResult) []string {
	out := make([]string, 0, len(results))
	for _, r := range results {
		if r.Accepted {
			out = append(out, r.Address)
		}
	}
	return out
}

// mergeMineBlockForward is one ADDITIONAL merge-mine-chain leg of an
// ALGO_RXM block find that genuinely cleared its own target on the
// SAME submission as the primary (Monero) leg -- see
// handleSubmit's ALGO_RXM case (mergeMineForwards) and
// forwardBlock's mergeMineChain parameter.
type mergeMineBlockForward struct {
	chainName string // e.g. "TARI" -- becomes poolpb.Block.MergeMineChain
	hashHex   string // that chain's own real, confirmed block hash
}

func matchMergeMineForwards(configured []MergeMineChainConfig, auxChains []jobs.AuxChainResult) []mergeMineBlockForward {
	var out []mergeMineBlockForward
	for _, mc := range configured {
		for _, aux := range auxChains {
			if aux.ChainID == mc.AuxChainID && aux.Hash != "" {
				// Never turn a malformed auxiliary response into a rejected
				// primary share. Other chains own their hash formats.
				if mc.Name == "TARI" && !poolpb.ValidTariBlockHash(aux.Hash) {
					continue
				}
				out = append(out, mergeMineBlockForward{chainName: mc.Name, hashHex: aux.Hash})
				break
			}
		}
	}
	return out
}

func (s *Session) forwardShare(share *poolpb.Share) {
	if s.server.transport == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.server.transport.SubmitShare(ctx, share); err != nil {
		s.server.logger.Printf("direct: failed to forward share to backend for session %s: %v", s.SessionID, err)
		s.server.recordTransportError("share")
		return
	}
	s.server.recordTransportSuccess("share")
}

func (s *Session) forwardBlock(share *poolpb.Share, job *jobs.Job, blockHashHex string, mergeMineChain string) {
	if s.server.transport == nil {
		return
	}
	pbBlock := &poolpb.Block{
		Algo: job.Algo, Network: s.server.network, Hash: blockHashHex,
		Difficulty: leaflib.SafeInt64(job.NetworkTargetDifficulty), Height: int64(job.Height),
		Timestamp: time.Now().Unix(), PoolType: s.server.poolType, PoolId: s.server.poolID, Valid: true,
	}
	if mergeMineChain != "" {
		pbBlock.MergeMineChain = &mergeMineChain
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.server.blockForwardTimeout)
	defer cancel()
	if err := s.server.transport.SubmitBlock(ctx, pbBlock); err != nil {
		s.server.logger.Printf("direct: failed to report found block to backend for session %s: %v", s.SessionID, err)
		s.server.recordTransportError("block")
		return
	}
	s.server.recordTransportSuccess("block")
}

func (s *Session) writeGeneralResponseAsync(id int, errMsg, result string) {
	leaflib.WriteGeneralResponse(s.WriteJSONAsync, leaflib.IsLegacyWireAlgo(s.server.algo), id, errMsg, result)
}

func (s *Session) writeShareResponse(id int, accepted bool, errMsg string) {
	s.server.recordShare(accepted)
	s.server.debugLogger.Debugf("direct: submit result: session=%s accepted=%v reason=%q", s.SessionID, accepted, errMsg)
	leaflib.WriteShareResponse(s.WriteShareJSON, leaflib.IsLegacyWireAlgo(s.server.algo), id, accepted, errMsg)
}

func (s *Session) rejectShare(id int, category, errMsg string) {
	s.server.recordShareRejectionReason(category)
	s.writeShareResponse(id, false, errMsg)
}

func (s *Session) jobPayload(job *jobs.Job) stratum.JobPayload {
	s.RecordJob(job)
	return job.Payload(s.XN(), s.Identity().Agent)
}

// onRelogin discards the job state that belonged to the previous
// identity. A fresh job-cache key gives the new identity a job with no
// used nonces, so its shares cannot collide with the old identity's; a
// fresh extranonce keeps its nonce space distinct on the wire too.
func (s *Session) onRelogin() {
	s.jobKey.Store(leaflib.NewJobCacheKey(s.SessionID))
	if newXN, err := newSessionXN(); err != nil {
		s.server.logger.Printf("direct: session %s re-login: failed to roll a fresh xn, keeping previous xn %q: %v", s.SessionID, s.XN(), err)
	} else {
		s.xn.Store(newXN)
	}
}
