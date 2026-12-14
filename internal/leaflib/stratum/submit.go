// Copyright and license: see repository LICENSE (MIT).
package stratum

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

// Share rejection reasons passed to Hooks.RejectShare. Solo's and
// direct's metrics packages declare the same label values; the proxy
// does not break rejections down by reason and ignores them.
const (
	RejectMalformedSubmitRequest = "malformed_submit_request"
	RejectStaleOrUnknownJob      = "stale_or_unknown_job"
	RejectJobExpired             = "job_expired"
	RejectBannedAddress          = "banned_address"
	RejectInvalidXNonce          = "invalid_xnonce"
	RejectMalformedNonce         = "malformed_nonce"
)

// BeginSubmit is the part of a submit that is the same in every mode. It
// requires a logged-in session, decodes the request, and resolves the
// job, which must be one this session was issued, still within the
// server's maximum job age, and for an address that has not been banned
// since login.
//
// ok is false when the submit was refused; the reply has been sent and
// the handler just returns. A submit against an unknown or expired job
// also triggers the mode's OnStaleSubmit, so a miner stuck on a dead job
// is handed a live one.
func (s *SessionCore[J]) BeginSubmit(req Request) (submit SubmitRequest, job J, ok bool) {
	var none J
	if !s.LoggedIn.Load() {
		s.WriteGeneralResponse(req.ID, "login required before submit", "")
		return submit, none, false
	}
	if len(req.Params) == 0 {
		s.hooks.RejectShare(req.ID, RejectMalformedSubmitRequest, "submit requires params")
		return submit, none, false
	}
	if err := json.Unmarshal(req.Params, &submit); err != nil {
		s.hooks.RejectShare(req.ID, RejectMalformedSubmitRequest, fmt.Sprintf("invalid submit params: %v", err))
		return submit, none, false
	}

	s.debugf("%s: submit received: session=%s job_id=%s nonce=%s result=%s", s.hooks.Mode, s.SessionID, submit.JobID, submit.Nonce, submit.Result)

	// Only a job this session was actually issued is accepted; another
	// session's job id is as unknown as a made-up one.
	job, found := s.OwnJob(submit.JobID)
	if !found {
		s.hooks.RejectShare(req.ID, RejectStaleOrUnknownJob, fmt.Sprintf("unknown or stale job_id: %s", submit.JobID))
		s.staleSubmit()
		return submit, none, false
	}

	if maxAge := s.hooks.JobMaxAge(); maxAge > 0 {
		if age := time.Since(job.IssuedAt()); age > maxAge {
			s.hooks.RejectShare(req.ID, RejectJobExpired, fmt.Sprintf("job expired: job_id %s was issued %s ago (max age %s)", submit.JobID, age.Round(time.Second), maxAge))
			s.staleSubmit()
			return submit, none, false
		}
	}

	// A ban applied after login takes effect on the next share.
	if cache := s.hooks.AddressFlags(); cache != nil {
		if address := s.Identity().Address; cache.Get(address).Banned {
			s.hooks.Logger.Printf("%s: rejecting submit for now-banned address %s (session %s)", s.hooks.Mode, address, s.SessionID)
			s.hooks.RejectShare(req.ID, RejectBannedAddress, "this address is banned from this pool")
			return submit, none, false
		}
	}
	return submit, job, true
}

func (s *SessionCore[J]) staleSubmit() {
	if s.hooks.OnStaleSubmit != nil {
		s.hooks.OnStaleSubmit()
	}
}

// DecodeSubmitNonce checks and decodes a submit's nonce for a job of the
// given algo. On failure reason is the rejection reason and msg the
// miner-facing text; on success reason is "".
//
// RandomX-family miners send a 4-byte nonce; 8 bytes is accepted for
// clients that send the wider form, and the caller decides which bytes
// it uses. Every other algo sends 8 bytes that must start with the
// session's extranonce (xn, lower-case hex), which is what keeps two
// sessions on the same template from searching the same nonce space.
func DecodeSubmitNonce(algo poolpb.Algo, nonceHex, xn string) (nonce []byte, reason, msg string) {
	randomX := IsRandomXFamily(algo)
	if !randomX && !strings.HasPrefix(strings.ToLower(nonceHex), xn) {
		return nil, RejectInvalidXNonce, fmt.Sprintf("Invalid XNonce %v", nonceHex)
	}
	nonce, err := hex.DecodeString(nonceHex)
	if randomX {
		if err != nil || (len(nonce) != 4 && len(nonce) != 8) {
			return nil, RejectMalformedNonce, "nonce must be 4 bytes for RandomX-family (rx/0) jobs, hex-encoded uint32"
		}
		return nonce, "", ""
	}
	if err != nil || len(nonce) != 8 {
		return nil, RejectMalformedNonce, "nonce must be 8 bytes, hex-encoded uint64"
	}
	return nonce, "", ""
}
