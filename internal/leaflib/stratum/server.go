// Copyright and license: see repository LICENSE (MIT).
package stratum

import (
	"sync/atomic"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/addressflags"
)

// ServerCore is the server-level configuration that every leaf mode
// carries and exposes the same way. Each mode's Server embeds it.
//
// It holds settings only. The modes' metrics, stats and job plumbing
// differ and stay in each mode for now.
//
// The fields are exported because the modes live in other packages; set
// them through the methods below. The plain fields (not the atomics) are
// configuration: set them before the server accepts connections.
type ServerCore struct {
	// AddressFlags is the per-address ban/flag cache consulted at login;
	// nil disables the check.
	AddressFlags *addressflags.Cache

	// HideRemoteAddress hides miner IP addresses on the stats page.
	HideRemoteAddress atomic.Bool

	// StatsPageMaxSessions caps the session rows shown on the stats page.
	StatsPageMaxSessions int

	// InvalidShareGuardConfig is the invalid-share disconnect policy
	// given to each new session.
	InvalidShareGuardConfig leaflib.InvalidShareGuardConfig

	// MinUnsolicitedPushIntervalNanos is the floor between unsolicited
	// job pushes to one session, in nanoseconds. Read it through
	// MinUnsolicitedPushInterval.
	MinUnsolicitedPushIntervalNanos atomic.Int64
}

// EnableAddressFlags installs the address-flags cache used at login.
func (s *ServerCore) EnableAddressFlags(cache *addressflags.Cache) {
	s.AddressFlags = cache
}

// SetHideRemoteAddress controls whether the stats page shows miner IPs.
func (s *ServerCore) SetHideRemoteAddress(hide bool) {
	s.HideRemoteAddress.Store(hide)
}

// SetStatsPageMaxSessions caps the session rows shown on the stats page.
func (s *ServerCore) SetStatsPageMaxSessions(max int) {
	s.StatsPageMaxSessions = max
}

// SetInvalidShareGuardConfig sets the invalid-share disconnect policy for
// sessions created from now on. Unset numeric fields take their defaults;
// Enabled is taken as given.
func (s *ServerCore) SetInvalidShareGuardConfig(cfg leaflib.InvalidShareGuardConfig) {
	s.InvalidShareGuardConfig = cfg.Normalized()
	s.InvalidShareGuardConfig.Enabled = cfg.Enabled
}

// MinUnsolicitedPushInterval returns the floor between unsolicited job
// pushes to one session.
func (s *ServerCore) MinUnsolicitedPushInterval() time.Duration {
	return time.Duration(s.MinUnsolicitedPushIntervalNanos.Load())
}

// SetMinUnsolicitedPushInterval sets the floor between unsolicited job
// pushes to one session. It is safe to call while the server runs.
func (s *ServerCore) SetMinUnsolicitedPushInterval(interval time.Duration) {
	s.MinUnsolicitedPushIntervalNanos.Store(int64(interval))
}
