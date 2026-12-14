// Copyright and license: see repository LICENSE (MIT).
package stratum

import (
	"github.com/Jagtech-Services/go-crypto-pool/internal/coinprofile"
	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

// IsMoneroFamilyAlgo reports whether algo is served by a
// monerod-JSON-RPC-compatible NodeClient (MoneroNodeClient,
// monero_node.go) -- ALGO_RXM (the existing, untouched Tari-merge-
// mined-Monero path) OR any confirmed standalone coin in
// internal/coinprofile.Registry (ALGO_XMR and the other new algo
// values). Used by MoneroNodeClient.GetBlockTemplate's own algo gate
// and by leaf-solo/leaf-direct's coin-conditional NodeClient
// construction.
func IsMoneroFamilyAlgo(algo poolpb.Algo) bool {
	if algo == poolpb.Algo_ALGO_RXM {
		return true
	}
	_, ok := coinprofile.ByAlgo(algo)
	return ok
}
