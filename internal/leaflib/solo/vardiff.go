// Copyright and license: see repository LICENSE (MIT).
package solo

import (
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/stratum"
)

// proxyForcedTargetTimeSeconds is the target time forced on a detected
// proxy session; see stratum.ProxyForcedTargetTimeSeconds.
const proxyForcedTargetTimeSeconds = stratum.ProxyForcedTargetTimeSeconds

type VardiffConfig = leaflib.VardiffConfig

// defaultVardiffConfig delegates to leaflib.DefaultVardiffConfig.
func defaultVardiffConfig() VardiffConfig {
	return leaflib.DefaultVardiffConfig()
}

// computeRetarget delegates to leaflib.ComputeRetarget — see that
// function's doc comment for the full, numbered behavior contract
// (unchanged by this move, just relocated).
func computeRetarget(curDiff, hashes uint64, connSeconds, targetTime int, minDiff, maxDiff uint64) (newDiff uint64, changed bool) {
	return leaflib.ComputeRetarget(curDiff, hashes, connSeconds, targetTime, minDiff, maxDiff)
}
