// Copyright and license: see repository LICENSE (MIT).
package solo

import (
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/jobs"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/stratum"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/workpool"
)

type (
	Request       = stratum.Request
	LoginRequest  = stratum.LoginRequest
	SubmitRequest = stratum.SubmitRequest
	JobPayload    = stratum.JobPayload
	LoginResult   = stratum.LoginResult
	LoginResponse = stratum.LoginResponse
	JobPush       = stratum.JobPush
	LoginFields   = stratum.LoginFields
	PortConfig    = stratum.PortConfig
	TrustConfig   = stratum.TrustConfig
	MinerTrust    = stratum.MinerTrust
	TrustSnapshot = stratum.TrustSnapshot

	AsyncValidationPool = workpool.AsyncValidationPool

	RPCError            = stratum.RPCError
	ShareResult         = stratum.ShareResult
	ErrorResponse       = stratum.ErrorResponse
	ShareResponse       = stratum.ShareResponse
	LegacyErrorResponse = stratum.LegacyErrorResponse
	LegacyShareResponse = stratum.LegacyShareResponse
)

const (
	LegacyNiceHashDifficulty = stratum.LegacyNiceHashDifficulty

	AsyncValidationQueueSize              = workpool.AsyncValidationQueueSize
	DefaultAsyncValidationQueueMultiplier = workpool.DefaultAsyncValidationQueueMultiplier
)

var (
	ValidateAddressForAlgo         = jobs.ValidateAddressForAlgo
	ClaimedRandomXFamilyDifficulty = jobs.ClaimedRandomXFamilyDifficulty
	ErrTooManyLoginOptions         = stratum.ErrTooManyLoginOptions

	ParseLoginFields    = stratum.ParseLoginFields
	IsXNPProxyAgent     = stratum.IsXNPProxyAgent
	IsGenericProxyAgent = stratum.IsGenericProxyAgent
	IsMoneroFamilyAlgo  = stratum.IsMoneroFamilyAlgo
	IsRandomXFamily     = stratum.IsRandomXFamily
	NewMinerTrust       = stratum.NewMinerTrust

	NewAsyncValidationPool          = workpool.NewAsyncValidationPool
	DefaultAsyncValidationQueueSize = workpool.DefaultAsyncValidationQueueSize
	DefaultAsyncValidationWorkers   = workpool.DefaultAsyncValidationWorkers
)
