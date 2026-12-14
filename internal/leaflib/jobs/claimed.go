// Copyright and license: see repository LICENSE (MIT).
package jobs

import (
	"encoding/hex"
	"fmt"

	"github.com/Jagtech-Services/go-crypto-pool/internal/coinprofile"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

// ClaimedRandomXFamilyDifficulty decodes a miner's claim using the
// algorithm that issued the job. Callers still validate the proof.
func ClaimedRandomXFamilyDifficulty(algo poolpb.Algo, resultHex string) (uint64, error) {
	hashBytes, err := hex.DecodeString(resultHex)
	if err != nil {
		return 0, fmt.Errorf("claimed result hash is not valid hex: %w", err)
	}
	switch algo {
	case poolpb.Algo_ALGO_RXT:
		return leaflib.RXTLittleEndianDifficulty(hashBytes)
	case poolpb.Algo_ALGO_RXM:
		return MoneroDifficultyFromHash(hashBytes)
	default:
		// Every standalone monerod-family coin algo added via
		// internal/coinprofile.Registry (ALGO_XMR and below) shares
		// RXM's own real Monero check_hash_128 difficulty formula --
		// they are all confirmed, unmodified-RandomX monero-project/
		// monero source forks (see that package's doc comment), so
		// their claimed result hash has the exact same real
		// on-wire/on-chain shape Monero's own does.
		if _, ok := coinprofile.ByAlgo(algo); ok {
			return MoneroDifficultyFromHash(hashBytes)
		}
		return 0, fmt.Errorf("ClaimedRandomXFamilyDifficulty: algo %v is not a RandomX-family algo", algo)
	}
}
