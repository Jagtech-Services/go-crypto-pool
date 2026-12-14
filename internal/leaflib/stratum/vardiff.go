// Copyright and license: see repository LICENSE (MIT).
package stratum

import (
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
)

// ProxyForcedTargetTimeSeconds is the share target time forced on a
// session whose login identifies it as a mining proxy (xmr-node-proxy and
// friends). A proxy aggregates many miners, so the port's ordinary target
// time would leave it submitting far too rarely to track its hashrate;
// the override is unconditional and not configurable.
const ProxyForcedTargetTimeSeconds = 10

// MaybeRetarget commits the new difficulty only after building a job.
func (s *SessionCore[J]) MaybeRetarget() {
	s.PushMu.Lock()
	defer s.PushMu.Unlock()
	// A difficulty pinned at login is never retargeted. A detected proxy
	// that asked for a fixed difficulty is exempted from the pin at login,
	// so it does not reach here as fixed.
	if s.FixedDiff.Load() {
		return
	}

	cfg := s.hooks.Vardiff()
	connSeconds := int(time.Since(s.ConnectedAt).Seconds())
	if connSeconds < int(cfg.RetargetInterval.Seconds()) {
		return
	}

	mode, label := s.hooks.Mode, s.logLabel()
	if !s.UnsolicitedPushAllowed() {
		s.debugf("%s: vardiff retarget for session %s%s skipped this tick: within the %v minimum unsolicited-push interval since this session's last unsolicited push", mode, s.SessionID, label, s.hooks.MinUnsolicitedPushInterval())
		return
	}

	curDiff := s.CurrentDifficulty.Load()

	hashes := s.HashesAccumulated.Load()

	minDiff := cfg.MinDifficulty
	if floor := s.ForcedMinDifficulty.Load(); floor > minDiff {
		minDiff = floor
	}

	// A forced target time (detected proxy) always wins over the port's.
	targetTime := cfg.TargetTime
	if forced := s.ForcedTargetTime.Load(); forced != 0 {
		targetTime = int(forced)
	}

	newDiff, changed := leaflib.ComputeRetarget(curDiff, hashes, connSeconds, targetTime, minDiff, cfg.MaxDifficulty)
	s.debugf("%s: vardiff check: session=%s%s cur_diff=%d hashes=%d conn_seconds=%d changed=%v", mode, s.SessionID, label, curDiff, hashes, connSeconds, changed)
	if !changed {
		return
	}

	job, err := s.hooks.Restamp(newDiff)
	if err != nil {
		s.logf("%s: vardiff retarget for session %s%s failed to build a job at difficulty %d: %v", mode, s.SessionID, label, newDiff, err)
		return
	}
	s.CurrentDifficulty.Store(newDiff)

	// A racing template-change repush may already have delivered this
	// exact job at this difficulty; the difficulty is still right to
	// store, but the job is not sent twice.
	if s.AlreadyDelivered(job) {
		return
	}
	s.logf("%s: vardiff retarget for session %s%s: %d -> %d (hashes=%d, connSeconds=%d)", mode, s.SessionID, label, curDiff, newDiff, hashes, connSeconds)
	s.PushJob(job)
	// Recorded only for a push that reached the wire, so a no-op tick
	// does not use up the session's push window.
	s.RecordUnsolicitedPush()
}

func (s *SessionCore[J]) debugf(format string, args ...any) {
	if s.hooks.Debugf != nil {
		s.hooks.Debugf(format, args...)
	}
}

// logLabel is the mode's extra per-session log detail, with a leading
// space, or "" when the mode has none.
func (s *SessionCore[J]) logLabel() string {
	if s.hooks.LogLabel == nil {
		return ""
	}
	if l := s.hooks.LogLabel(); l != "" {
		return " (" + l + ")"
	}
	return ""
}
