// Copyright and license: see repository LICENSE (MIT).
package solo

import (
	"context"
	"encoding/binary"

	"fmt"
	"sync/atomic"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/addressflags"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/jobs"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/solo/metrics"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/stratum"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/validator"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

type Session struct {
	// SessionCore is the state and behaviour shared by every leaf mode
	// (connection, identity, difficulty, issued jobs, push bookkeeping).
	stratum.SessionCore[*Job]

	server *Server
	xn     atomic.Value // string

	jobKey atomic.Value // string

	lastFreshJobPushUnixNano atomic.Int64

	pushFreshJobOnStaleSubmitNow func() time.Time
}

// XN is the single accessor every read site now goes through instead
// of loading the xn field directly — see that field's own doc comment
// for why it is an atomic.Value (mutable across a re-login) rather
// than a plain string. Never returns an unset/wrong-type value in
// practice: newSession always seeds it with a real string before this
// session is ever reachable from another goroutine.
func (s *Session) XN() string {
	xn, _ := s.xn.Load().(string)
	return xn
}

// JobKey is the single accessor every read site goes through instead
// of loading the jobKey field directly — see that field's own doc
// comment for what it is, why it is NOT s.xn, and why it is an
// atomic.Value (rolled on every re-login) rather than a plain string.
// Never returns an unset/wrong-type value in practice: newSession
// always seeds it with a real key before this session is ever
// reachable from another goroutine.
func (s *Session) JobKey() string {
	key, _ := s.jobKey.Load().(string)
	return key
}

const defaultSessionJobHistorySize = 8

func newSession(mc *leaflib.ManagedConnection, server *Server, startingDifficulty uint64) *Session {
	id, _ := newRandomHexID() // collisions are cosmetic only (diagnostic/session id, not consensus data)
	// Assigned once, here, at connect time — see the xn field's doc
	// comment. A crypto/rand read failure here is exceptionally rare
	// (would indicate a broken system RNG); falling back to the
	// all-zeros xn "0000" rather than panicking or dropping the
	// connection keeps this session merely un-partitioned from any
	// other all-zeros-fallback session instead of unusable.
	xn, err := newSessionXN()
	if err != nil {
		xn = "0000"
		server.logger.Printf("solo: failed to generate session xn, falling back to %q: %v", xn, err)
	}
	s := &Session{server: server}
	s.Init(mc, id, startingDifficulty, defaultSessionJobHistorySize, server.InvalidShareGuardConfig)
	s.bind()
	s.xn.Store(xn)
	// The job-cache identity this session's *Job is looked up under —
	// deliberately NOT s.xn (see the jobKey field's own doc comment
	// and leaflib.NewJobCacheKey). Unique by construction, so unlike
	// the xn fallback above there is no error/collision path here at
	// all.
	s.jobKey.Store(leaflib.NewJobCacheKey(id))

	return s
}

// bind plugs this mode's handlers and server settings into the shared
// session core. newSession calls it; a test that builds a Session by hand
// and then drives it through the core must call it too.
func (s *Session) bind() {
	s.Bind(stratum.Hooks[*Job]{
		GenericProxyVardiff:        true,
		Mode:                       "solo",
		Logger:                     s.server.logger,
		LegacyWire:                 func() bool { return leaflib.IsLegacyWireAlgo(s.server.jobManager.Algo()) },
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
		JobPayload:                 func(job *Job) any { return s.jobPayload(job) },
		JobFor: func(ctx context.Context, d uint64) (*Job, error) {
			return s.server.jobManager.JobForSessionAtDifficulty(ctx, s.JobKey(), d)
		},
		Restamp: func(d uint64) (*Job, error) {
			return s.server.jobManager.RestampDifficulty(context.Background(), s.JobKey(), d)
		},
	})
}

func (s *Session) handleLogin(req Request) {
	login, ok := s.DecodeLogin(req)
	if !ok {
		return
	}

	algo := s.server.jobManager.Algo()
	loginFields, err := ParseLoginFields(algo, login.Login, login.Agent, s.CurrentDifficulty.Load(), s.server.vardiff.MinDifficulty, s.server.vardiff.MaxDifficulty)
	if err != nil {
		s.WriteGeneralResponse(req.ID, err.Error(), "")
		return
	}
	if err := ValidateAddressForAlgo(algo, loginFields.Address); err != nil {
		s.server.recordLoginRejection(metrics.LoginRejectionReasonInvalidAddressFormat)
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

	// The job goes out inside the login reply.
	_, err = s.DeliverJob(context.Background(), stratum.DeliverRequested, func(job *Job) {
		s.WriteJSON(LoginResponse{
			ID:      req.ID,
			JsonRPC: "2.0",
			Result:  LoginResult{ID: s.SessionID, Job: s.jobPayload(job), Status: "OK"},
			Status:  "OK",
		})
	})
	if err != nil {
		s.server.logger.Printf("solo: failed to get job for session %s (job_key %s): %v", s.SessionID, s.JobKey(), err)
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
		s.server.logger.Printf("solo: failed to get job for session %s (job_key %s): %v", s.SessionID, s.JobKey(), err)
		s.WriteGeneralResponse(req.ID, "no job template available yet, retry shortly", "")
	}
}

const freshJobOnStaleSubmitMinInterval = 10 * time.Second

func (s *Session) pushFreshJobOnStaleSubmit() {
	now := time.Now
	if s.pushFreshJobOnStaleSubmitNow != nil {
		now = s.pushFreshJobOnStaleSubmitNow
	}
	nowNanos := now().UnixNano()
	if last := s.lastFreshJobPushUnixNano.Load(); nowNanos-last < int64(freshJobOnStaleSubmitMinInterval) {
		return
	} else if !s.lastFreshJobPushUnixNano.CompareAndSwap(last, nowNanos) {
		// Lost the race to another concurrent call for this same
		// session -- that call is the one that gets to actually push
		// (or itself lost to a still-newer one); this call is a
		// no-op rather than retrying, which is exactly the "no more
		// than once per window" property this throttle exists to
		// enforce.
		return
	}

	// RACE FIX: see Session.pushMu's own doc comment -- the
	// fetch -> alreadyDelivered check -> push sequence here must be
	// serialized against MaybeRetarget/invalidateAndRepushJobs/
	// handleLogin/handleGetJob's own identical critical sections for
	// THIS session, otherwise alreadyDelivered below can pass
	// concurrently with one of those and this session gets handed
	// two job pushes in quick succession.
	if _, err := s.DeliverJob(context.Background(), stratum.DeliverRefresh, nil); err != nil {
		s.server.logger.Printf("solo: failed to fetch fresh job for session %s (job_key %s) after a stale-job-class submit rejection: %v", s.SessionID, s.JobKey(), err)
	}
}

const (
	c29SubmitEdgeBits  = jobs.C29SubmitEdgeBits
	c29SubmitCycleSize = jobs.C29SubmitCycleSize
)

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
			s.rejectShare(req.ID, metrics.RejectionReasonMissingClaimedResult, "monero (rxm) submit requires a claimed result hash in \"result\"")
			return
		}
		var (
			blob    []byte
			blobErr error
		)
		if submit.WorkerNonce != nil && submit.PoolNonce != nil {
			blob, blobErr = MoneroHashingBlobForXNPSubmit(job, nonce, *submit.WorkerNonce, *submit.PoolNonce)
		} else {
			blob, blobErr = MoneroHashingBlobForSubmit(job, nonce)
		}
		if blobErr != nil {
			s.rejectShare(req.ID, metrics.RejectionReasonInternalError, fmt.Sprintf("failed to build monero randomx verification blob: %v", blobErr))
			return
		}
		share = &poolpb.Share{
			Algo:           job.Algo,
			Network:        s.server.network,
			BlockDiff:      safeInt64(job.StaticDifficulty),
			BlockHeight:    int64(job.Height),
			PaymentAddress: s.Identity().Address,
			Identifier:     s.Identity().Worker,
			RawProof: &poolpb.Share_RandomxProof{
				RandomxProof: &poolpb.RandomXProof{
					Blob:      blob,
					SeedHash:  job.VmKey,
					ResultHex: submit.Result,
				},
			},
		}
	case poolpb.Algo_ALGO_C29:
		// Real C29 submit wire shape, ported exactly from
		// go-tari-c29-solo-stratum's messages.MinerRPCSubmit: the
		// 42-edge cycle rides in "pow", absent from SHA3X's submit
		// shape entirely.
		if len(submit.POW) != c29SubmitCycleSize {
			s.rejectShare(req.ID, metrics.RejectionReasonInvalidPowShape, fmt.Sprintf("pow must carry exactly %d edges for a C29 cycle, got %d", c29SubmitCycleSize, len(submit.POW)))
			return
		}
		// CONFIRMED DIFFERENT FROM SHA3X: C29 decodes its nonce
		// BIG-ENDIAN (go-tari-c29-solo-stratum's miner.go SubmitJob:
		// `nonce := binary.BigEndian.Uint64(b)`), not little-endian.
		nonce = binary.BigEndian.Uint64(nonceBytes)
		share = &poolpb.Share{
			Algo:           poolpb.Algo_ALGO_C29,
			Network:        s.server.network,
			BlockDiff:      safeInt64(job.StaticDifficulty),
			BlockHeight:    int64(job.Height),
			PaymentAddress: s.Identity().Address,
			Identifier:     s.Identity().Worker,
			RawProof: &poolpb.Share_C29Proof{
				C29Proof: &poolpb.C29Proof{
					EdgeBits: c29SubmitEdgeBits,
					Cycle:    submit.POW,
					Header:   job.Header,
					Nonce:    nonce,
				},
			},
		}
	case poolpb.Algo_ALGO_RXT:
		if len(nonceBytes) == 4 {
			nonce = uint64(binary.BigEndian.Uint32(nonceBytes))
		} else {
			nonce = binary.BigEndian.Uint64(nonceBytes)
		}

		if submit.Result == "" {
			s.rejectShare(req.ID, metrics.RejectionReasonMissingClaimedResult, "rxt submit requires a claimed result hash in \"result\"")
			return
		}

		// Build the real 76-byte Tari mining blob (rxt.go's
		// createTariMiningBlob, ported byte-for-byte from the real
		// Tari Rust create_tari_mining_blob) from THIS job's own
		// mining-hash material and pow_data, and the submitted nonce.
		// TariPowDataFromJob (node.go) is the explicitly-named escape
		// hatch for reaching into job.TemplateData's real Tari pow_data
		// — RXT's own blob format is genuinely Tari-protocol-specific
		// and isn't part of the coin-agnostic Job/NodeClient shell.
		powData := TariPowDataFromJob(job)
		blob := createTariMiningBlob(job.Header, nonce, rxtPowAlgoByte, powData)

		share = &poolpb.Share{
			Algo:           poolpb.Algo_ALGO_RXT,
			Network:        s.server.network,
			BlockDiff:      safeInt64(job.StaticDifficulty),
			BlockHeight:    int64(job.Height),
			PaymentAddress: s.Identity().Address,
			Identifier:     s.Identity().Worker,
			RawProof: &poolpb.Share_RandomxProof{
				RandomxProof: &poolpb.RandomXProof{
					Blob:      blob,
					SeedHash:  job.VmKey,
					ResultHex: submit.Result,
				},
			},
		}
	default:
		// SHA3X (and, defensively, any legacy/unstamped
		// ALGO_UNSPECIFIED job — matches JobManagerConfig.Algo's own
		// SHA3X-default normalization): unchanged from before C29
		// support existed.
		nonce = binary.LittleEndian.Uint64(nonceBytes)
		share = &poolpb.Share{
			Algo:           poolpb.Algo_ALGO_SHA3X,
			Network:        s.server.network,
			BlockDiff:      safeInt64(job.StaticDifficulty),
			BlockHeight:    int64(job.Height),
			PaymentAddress: s.Identity().Address,
			Identifier:     s.Identity().Worker,
			RawProof: &poolpb.Share_Sha3XProof{
				Sha3XProof: &poolpb.SHA3XProof{
					Header: job.Header,
					Nonce:  nonce,
				},
			},
		}
	}

	if !job.MarkNonceUsed(nonce) {
		s.rejectShare(req.ID, metrics.RejectionReasonDuplicateNonce, fmt.Sprintf("duplicate nonce: %s", submit.Nonce))
		s.pushFreshJobOnStaleSubmit()
		return
	}

	finishSubmit := func() {
		submitResult := metrics.ResultRejected
		defer func() {
			s.server.recordSubmitProcessing(submitResult, time.Since(start).Seconds())
		}()

		v, err := s.server.validators.Get(job.Algo)
		if err != nil {
			s.rejectShare(req.ID, metrics.RejectionReasonInternalError, fmt.Sprintf("no validator configured for this leaf's algo %v: %v", job.Algo, err))
			return
		}

		validateStart := time.Now()
		valid, err := v.Validate(context.Background(), share)
		s.server.recordSubmitValidation(leaflib.AlgoMetricLabel(job.Algo), time.Since(validateStart).Seconds())
		s.server.debugLogger.Debugf("solo: validation attempt: session=%s job_id=%s algo=%v valid=%v err=%v", s.SessionID, job.ID, job.Algo, valid, err)
		if err != nil && err != validator.ErrWrongProofType {
			s.rejectShare(req.ID, metrics.RejectionReasonInternalError, fmt.Sprintf("validation error: %v", err))
			return
		}
		if !valid {
			disconnect := s.InvalidShareGuard.RecordOutcome(false)
			s.rejectShare(req.ID, metrics.RejectionReasonClaimedDifficultyOrCryptoInvalid, "share does not meet configured difficulty or is cryptographically invalid")
			if disconnect {
				s.server.logger.Printf("solo: disconnecting session %s (address %s): exceeded consecutive invalid-share threshold", s.SessionID, s.Identity().Address)
				s.MC.Close("exceeded consecutive invalid-share threshold")
			}
			return
		}
		s.InvalidShareGuard.RecordOutcome(true)

		// Valid share (met the configured static share difficulty). This is
		// local diagnostic/hashrate-estimation signal only — solo mode has
		// no share table and no backend to forward it to.
		s.ShareCount.Add(1)

		diff, candidate, err := s.server.node.BuildCandidateBlock(job, nonce, SubmitProof{Cycle: submit.POW, ResultHex: submit.Result, WorkerNonce: submit.WorkerNonce, PoolNonce: submit.PoolNonce})
		if err != nil {
			// Infrastructure-only failure deriving the real difficulty of
			// an already-validated share (e.g. a zero C29 hash — see
			// validator.C29Difficulty's doc comment); this is not the
			// miner's fault, but there is nothing sound to compare
			// against job.NetworkTargetDifficulty, so reject rather than
			// silently mis-accept/mis-reject a block find.
			s.rejectShare(req.ID, metrics.RejectionReasonInternalError, fmt.Sprintf("difficulty derivation error: %v", err))
			return
		}

		if job.NetworkTargetDifficulty == 0 || diff < job.NetworkTargetDifficulty {
			// Accepted share, below block difficulty: this is the
			// vardiff accept-history signal (ported exactly from
			// go-tari-sha3x-solo-stratum's SubmitJob, `m.hashes +=
			// job.Target` at the "valid, non-block" accept point — see
			// vardiff.go's doc comment). job.StaticDifficulty is THIS
			// job's stamped difficulty, i.e. this session's current
			// vardiff value at the moment this share was accepted.
			s.HashesAccumulated.Add(job.StaticDifficulty)

			submitResult = metrics.ResultAccepted
			s.writeShareResponse(req.ID, true, "")
			return
		}

		var realBlockID string
		if auxSubmitter, ok := s.server.node.(AuxChainSubmitter); ok {
			realBlockID, _, err = auxSubmitter.SubmitBlockAuxChains(context.Background(), candidate)
		} else if idSubmitter, ok := s.server.node.(BlockIDSubmitter); ok {
			realBlockID, err = idSubmitter.SubmitBlockWithID(context.Background(), candidate)
		} else {
			err = s.server.node.SubmitBlock(context.Background(), candidate)
		}
		if err != nil {
			// Ported exactly from the reference (miner.go's SubmitJob,
			// SubmitBlock-error branch): the reference still increments
			// m.hashes here even though the wire response to the miner
			// is a rejection (their proof was cryptographically valid,
			// but the pool/node-level submission failed — that's not the
			// miner's fault to see as an accept, so mirror the
			// reference's choice byte-for-byte on both the wire response
			// AND the vardiff accounting, rather than "fixing" either).
			s.HashesAccumulated.Add(job.StaticDifficulty)

			s.server.logger.Printf("solo: SubmitBlock failed for session %s (job %s, height %d): %v", s.SessionID, job.ID, job.Height, err)
			// Real block ATTEMPT that failed at the node-submission
			// level — a genuinely different event from an ordinary
			// rejected share (the PoW was valid; distinguish it on
			// leaf_blocks_total, not leaf_shares_total).
			s.server.recordBlock(false)
			// Ported exactly from the reference (miner.go's SubmitJob,
			// SubmitBlock-error branch): the wire response to the miner is
			// still a rejection (their proof was cryptographically valid,
			// but the pool/node-level submission failed — that is not the
			// miner's fault to see as an accept, so mirror the reference's
			// choice here byte-for-byte rather than "fixing" it).
			s.rejectShare(req.ID, metrics.RejectionReasonBlockSubmitFailed, fmt.Sprintf("invalid block: %v", err))
			return
		}

		s.BlockCount.Add(1)
		if realBlockID != "" {
			s.server.logger.Printf("solo: BLOCK FOUND by session %s (address %s) at height %d, job %s, diff %d, hash=%s", s.SessionID, s.Identity().Address, job.Height, job.ID, diff, realBlockID)
		} else {
			s.server.logger.Printf("solo: BLOCK FOUND by session %s (address %s) at height %d, job %s, diff %d", s.SessionID, s.Identity().Address, job.Height, job.ID, diff)
		}
		s.server.recordBlock(true)
		s.HashesAccumulated.Add(job.StaticDifficulty)

		submitResult = metrics.ResultAccepted
		s.writeShareResponse(req.ID, true, "")

		// A block was found; every cached per-session template is now
		// stale
		// (built against a tip that no longer exists). Invalidate the
		// whole cache (this also fires JobManager's subscribers, which
		// triggers Server.invalidateAndRepushJobs to regenerate+push fresh
		// jobs to every connected session) rather than waiting out the
		// tip-poll interval.
		go s.server.jobManager.InvalidateAll(TemplateSourceLocal)
	}

	if IsRandomXFamily(job.Algo) {
		claimedDiff, err := ClaimedRandomXFamilyDifficulty(job.Algo, submit.Result)
		if err != nil {
			// Malformed hex, or a degenerate all-zero claimed hash —
			// see ClaimedRandomXFamilyDifficulty's own doc comment for
			// why this is treated as an outright reject, matching how
			// either case was already eventually rejected before this
			// change (Validate's own hex-decode-failure branch, or
			// BuildCandidateBlock's own zero-hash guard).
			s.rejectShare(req.ID, metrics.RejectionReasonClaimedDifficultyOrCryptoInvalid, "share does not meet configured difficulty or is cryptographically invalid")
			return
		}
		if job.NetworkTargetDifficulty == 0 || claimedDiff < job.NetworkTargetDifficulty {
			if claimedDiff < job.StaticDifficulty {
				s.rejectShare(req.ID, metrics.RejectionReasonDifficultyFloorMiss, "share does not meet the job's configured difficulty")
				s.pushFreshJobOnStaleSubmit()
				return
			}
			s.ShareCount.Add(1)
			s.HashesAccumulated.Add(job.StaticDifficulty)

			// This path never enters finishSubmit (see this block's
			// own doc comment above: ordinary sub-block RXT/RXM
			// claims skip the real validator entirely) -- override
			// the top-level defer's default rejected result so this
			// genuine accept is recorded correctly on
			// SubmitProcessingSeconds.
			result = metrics.ResultAccepted
			s.writeShareResponse(req.ID, true, "")
			return
		}
		if ok := s.server.randomxPool.TrySubmit(finishSubmit); !ok {
			s.rejectShare(req.ID, metrics.RejectionReasonPoolSaturated, "validation pool is saturated or shutting down, please retry")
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

func (s *Session) writeShareResponse(id int, accepted bool, errMsg string) {
	// Every submit outcome (share or block, accepted or rejected)
	// flows through this single response-writing helper, so hooking
	// leaf_shares_total here — rather than at each individual
	// rejection call site in handleSubmit — captures every real
	// branch point exactly once, uniformly labeled by result, without
	// touching any of the actual accept/reject decision logic above.
	s.server.recordShare(accepted)
	s.server.debugLogger.Debugf("solo: submit result: session=%s accepted=%v reason=%q", s.SessionID, accepted, errMsg)
	leaflib.WriteShareResponse(s.WriteShareJSON, leaflib.IsLegacyWireAlgo(s.server.jobManager.Algo()), id, accepted, errMsg)
}

func (s *Session) rejectShare(id int, category, errMsg string) {
	s.server.recordShareRejectionReason(category)
	s.writeShareResponse(id, false, errMsg)
}

func (s *Session) jobPayload(job *Job) JobPayload {
	s.RecordJob(job)
	return job.Payload(s.XN(), s.Identity().Agent)
}

func algoWireName(algo poolpb.Algo) string {
	return leaflib.AlgoWireName(algo)
}

func diffToTargetHex(difficulty uint64) string {
	return leaflib.DiffToTargetHex(difficulty)
}

func safeInt64(v uint64) int64 {
	return leaflib.SafeInt64(v)
}

func cloneBlockWithNonce(block *tari_generated.Block, nonce uint64) *tari_generated.Block {
	return leaflib.CloneBlockWithNonce(block, nonce)
}

// cloneBlockWithC29Proof delegates to leaflib.CloneBlockWithC29Proof,
// passing this package's own c29SubmitEdgeBits constant and
// validator.C29EdgePacking explicitly (leaflib's version is
// parameterized on both, matching internal/leaflib/direct's own
// pre-extraction call shape exactly, since leaflib cannot import this
// package's unexported c29SubmitEdgeBits constant directly).
func cloneBlockWithC29Proof(block *tari_generated.Block, nonce uint64, cycle []uint64) *tari_generated.Block {
	return leaflib.CloneBlockWithC29Proof(block, nonce, cycle, c29SubmitEdgeBits, validator.C29EdgePacking)
}

// onRelogin discards the job state that belonged to the previous
// identity. A fresh job-cache key gives the new identity a job with no
// used nonces, so its shares cannot collide with the old identity's; a
// fresh extranonce keeps its nonce space distinct on the wire too.
func (s *Session) onRelogin() {
	s.jobKey.Store(leaflib.NewJobCacheKey(s.SessionID))
	if newXN, err := newSessionXN(); err != nil {
		s.server.logger.Printf("solo: session %s re-login: failed to roll a fresh xn, keeping previous xn %q: %v", s.SessionID, s.XN(), err)
	} else {
		s.xn.Store(newXN)
	}
}
