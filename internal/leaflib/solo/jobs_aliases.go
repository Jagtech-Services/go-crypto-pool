// Copyright and license: see repository LICENSE (MIT).
package solo

import (
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib/jobs"
)

// Keep existing session code and its test harnesses on the shared job types.
type (
	Job                = jobs.Job
	JobManager         = jobs.JobManager
	JobManagerConfig   = jobs.JobManagerConfig
	NodeClient         = jobs.NodeClient
	SubmitProof        = jobs.SubmitProof
	MoneroNodeClient   = jobs.MoneroNodeClient
	MoneroCandidate    = jobs.MoneroCandidate
	AuxChainResult     = jobs.AuxChainResult
	AuxChainSubmitter  = jobs.AuxChainSubmitter
	BlockIDSubmitter   = jobs.BlockIDSubmitter
	moneroTemplateData = jobs.MoneroTemplateData
)

const (
	TemplateSourceLocal = jobs.TemplateSourceLocal
	TemplateSourceRelay = jobs.TemplateSourceRelay
)

var (
	NewJobManager                     = jobs.NewJobManager
	NewMoneroNodeClient               = jobs.NewMoneroNodeClient
	TariPowDataFromJob                = jobs.TariPowDataFromJob
	MoneroHashingBlobForSubmit        = jobs.MoneroHashingBlobForSubmit
	MoneroHashingBlobForXNPSubmit     = jobs.MoneroHashingBlobForXNPSubmit
	moneroDifficultyFromHash          = jobs.MoneroDifficultyFromHash
	parseMoneroBlockHeaderNonceOffset = jobs.ParseMoneroBlockHeaderNonceOffset

	// Tests substitute deterministic session extranonces.
	newSessionXN = leaflib.NewSessionXN
)

func newRandomHexID() (string, error) { return leaflib.NewRandomHexID() }
