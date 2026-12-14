// Copyright and license: see repository LICENSE (MIT).

// Package jobs manages per-session mining work and builds candidates for
// direct and solo leaves. The relay uses the same node interfaces and types.
package jobs

// Cuckaroo29 proof parameters used by Tari.
const (
	C29SubmitEdgeBits  = 29
	C29SubmitCycleSize = 42
)
