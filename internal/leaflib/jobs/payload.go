// Copyright and license: see repository LICENSE (MIT).
package jobs

import (
	"encoding/hex"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/stratum"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

// Payload renders the same node-issued job for direct and solo miners.
// RXT requires a Tari mining blob. Monero proxies also need the raw
// template and nonce offsets when the reserved area is usable.
func (job *Job) Payload(xn, agent string) stratum.JobPayload {
	payload := stratum.JobPayload{
		Algo:   leaflib.AlgoWireName(job.Algo),
		Blob:   hex.EncodeToString(job.Header),
		Height: job.Height,
		JobID:  job.ID,
		Target: leaflib.DiffToTargetHex(job.StaticDifficulty),
	}
	if job.Algo == poolpb.Algo_ALGO_RXT {
		blob := leaflib.CreateTariMiningBlob(job.Header, 0, leaflib.RXTPowAlgoByte, TariPowDataFromJob(job))
		payload.Blob = hex.EncodeToString(blob)
	}
	if !stratum.IsRandomXFamily(job.Algo) {
		payload.XN = xn
	}
	if stratum.IsRandomXFamily(job.Algo) && len(job.VmKey) > 0 {
		payload.SeedHash = hex.EncodeToString(job.VmKey)
	}
	if stratum.IsXNPProxyAgent(agent) {
		difficulty := job.StaticDifficulty
		targetDiff := difficulty
		targetDiffHex := payload.Target
		payload.Difficulty = &difficulty
		payload.TargetDiff = &targetDiff
		payload.TargetDiffHex = &targetDiffHex
		switch {
		case stratum.IsMoneroFamilyAlgo(job.Algo):
			if job.ReservedOffsetUsable {
				rawBlobHex := hex.EncodeToString(job.RawTemplateBlob)
				reservedOffset := job.ReservedOffset
				clientNonceOffset := job.ReservedOffset + 12
				clientPoolOffset := job.ReservedOffset + 8
				payload.BlocktemplateBlob = &rawBlobHex
				payload.ReservedOffset = &reservedOffset
				payload.ClientNonceOffset = &clientNonceOffset
				payload.ClientPoolOffset = &clientPoolOffset
			}
		case job.Algo == poolpb.Algo_ALGO_RXT:
			blobHex := payload.Blob
			clientNonceOffset := leaflib.RXTXmrigNonceOffset
			payload.BlocktemplateBlob = &blobHex
			payload.ClientNonceOffset = &clientNonceOffset
		}
	}
	return payload
}
