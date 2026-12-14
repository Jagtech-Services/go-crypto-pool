// Copyright and license: see repository LICENSE (MIT).
package stratum

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
)

// Login rejection reasons recorded through Hooks.RecordLoginRejection.
// Each mode's metrics package declares the same label values.
const (
	LoginRejectInvalidParams = "invalid_params"
	LoginRejectEmptyAddress  = "empty_address"
	LoginRejectBanned        = "banned"
)

// DecodeLogin checks the JSON request and requires a non-empty login.
func (s *SessionCore[J]) DecodeLogin(req Request) (login LoginRequest, ok bool) {
	if len(req.Params) > 0 {
		if err := json.Unmarshal(req.Params, &login); err != nil {
			s.hooks.RecordLoginRejection(LoginRejectInvalidParams)
			s.WriteGeneralResponse(req.ID, fmt.Sprintf("invalid login params: %v", err), "")
			return login, false
		}
	}
	if login.Login == "" {
		s.hooks.RecordLoginRejection(LoginRejectEmptyAddress)
		s.WriteGeneralResponse(req.ID, "invalid address provided, please use a valid address", "")
		return login, false
	}
	return login, true
}

// Admission is a login the mode has parsed and validated, ready to
// become the session's identity.
type Admission struct {
	// Address is the validated payout address.
	Address string
	// Worker is the resolved worker name.
	Worker string
	// Agent is the miner's user agent, as sent.
	Agent string
	// Fields is the parsed login string (difficulty request, payment
	// id, ...).
	Fields LoginFields
}

// AdmitLogin is the second half of every mode's login handler. It
// refuses a banned address, then makes the login the session's identity
// and sets the session's difficulty state from it. It returns false when
// it rejected the login and has already replied.
//
// A session's difficulty pin and forced minimum belong to the identity
// that asked for them, so every login sets both from scratch: a re-login
// as a different miner does not inherit the previous one's. The forced
// proxy target time is different on purpose — a re-login is itself the
// sign of a proxy, so once set it stays for the connection.
//
// On return the session's current difficulty is the login's starting
// difficulty: the requested fixed difficulty if there was one, raised to
// the address's forced minimum. A mode may clamp it further before it
// delivers the first job.
func (s *SessionCore[J]) AdmitLogin(req Request, a Admission) bool {
	mode := s.hooks.Mode

	var forcedFloor uint64
	if cache := s.hooks.AddressFlags(); cache != nil {
		flags := cache.Get(a.Address)
		if flags.Banned {
			s.hooks.Logger.Printf("%s: rejecting login for banned address %s (session %s)", mode, a.Address, s.SessionID)
			s.hooks.RecordLoginRejection(LoginRejectBanned)
			s.WriteGeneralResponse(req.ID, "this address is banned from this pool", "")
			return false
		}
		forcedFloor = flags.ForcedMinDifficulty
	}

	identity := &leaflib.MinerIdentity{
		Address:    a.Address,
		Worker:     a.Worker,
		Agent:      a.Agent,
		PaymentID:  a.Fields.PaymentID,
		LoggedInAt: time.Now(),
	}

	// Serialize changes of identity with template delivery and retargets.
	s.PushMu.Lock()
	defer s.PushMu.Unlock()
	if s.LoggedIn.Load() {
		old := s.Identity()
		s.LoginHistory.Append(*old)
		s.hooks.RecordRelogin()
		s.ReloginDetected.Store(true)
		s.Jobs.Clear()
		s.LastDeliveredJobID.Store("")
		s.LastDeliveredDifficulty.Store(0)
		s.LastUnsolicitedPushUnixNano.Store(0)
		s.hooks.Logger.Printf("%s: session %s re-logged in: old identity address=%q worker=%q agent=%q payment_id=%q logged_in_at=%s -> new identity address=%q worker=%q agent=%q payment_id=%q",
			mode, s.SessionID,
			old.Address, old.Worker, old.Agent, old.PaymentID, old.LoggedInAt.Format(time.RFC3339),
			identity.Address, identity.Worker, identity.Agent, identity.PaymentID)
		// The mode drops whatever job state belonged to the previous
		// identity, so the new one starts on a job with no used nonces.
		if s.hooks.OnRelogin != nil {
			s.hooks.OnRelogin()
		}
	}

	s.Ident.Store(identity)

	// A proxy by agent, or anything that re-logs in, gets the short
	// proxy target time for the rest of the connection.
	if IsXNPProxyAgent(a.Agent) || IsGenericProxyAgent(a.Agent) || s.ReloginDetected.Load() {
		if s.ForcedTargetTime.Load() == 0 {
			s.ForcedTargetTime.Store(ProxyForcedTargetTimeSeconds)
		}
	}

	// A requested difficulty is the starting point for everyone, but it
	// only pins an ordinary miner: a proxy's hashrate moves as miners
	// join and leave, so it starts there and stays under vardiff.
	pinned := a.Fields.FixedDiff &&
		!a.Fields.XNPProxyExemptFromFixedDiffPin(a.Agent) &&
		!(s.hooks.GenericProxyVardiff && a.Fields.GenericProxyExemptFromFixedDiffPin(a.Agent))
	s.FixedDiff.Store(pinned)

	diff := s.CurrentDifficulty.Load()
	if a.Fields.FixedDiff {
		diff = a.Fields.Difficulty
	}
	// An operator-forced minimum wins over anything the miner asked for.
	s.ForcedMinDifficulty.Store(forcedFloor)
	if forcedFloor > diff {
		diff = forcedFloor
	}
	if s.hooks.AdjustLoginDifficulty != nil {
		diff = s.hooks.AdjustLoginDifficulty(diff)
	}
	s.CurrentDifficulty.Store(diff)
	s.LoggedIn.Store(true)
	return true
}

// WorkerName follows the public miner naming rules. Keep the entire
// password, including colons, when the miner did not supply a rig ID.
func WorkerName(login LoginRequest, fields LoginFields) string {
	worker := login.Pass
	if login.RigID != "" {
		worker = login.RigID
	}
	if worker == "" {
		worker = "x"
	}
	if worker == "x" && fields.Identifier != "" {
		worker = fields.Identifier
	}
	return worker
}
