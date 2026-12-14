// Copyright and license: see repository LICENSE (MIT).
package leaflib

import "time"

// UnsolicitedPushAllowed applies the optional per-connection interval.
// A zero interval preserves immediate template changes and retargets.
func UnsolicitedPushAllowed(lastPushUnixNano int64, minInterval time.Duration, now time.Time) bool {
	if minInterval <= 0 || lastPushUnixNano <= 0 {
		return true
	}
	return now.UnixNano()-lastPushUnixNano >= int64(minInterval)
}
