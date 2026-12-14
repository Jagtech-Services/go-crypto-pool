// Copyright and license: see repository LICENSE (MIT).
package poolpb

import "encoding/hex"

// ValidTariBlockHash recognizes the same 32-byte block identity at the
// leaf and at ingestion. A placeholder must not bind a finding share.
func ValidTariBlockHash(hash string) bool {
	var id [32]byte
	if len(hash) != hex.EncodedLen(len(id)) {
		return false
	}
	_, err := hex.Decode(id[:], []byte(hash))
	return err == nil && id != [32]byte{}
}
