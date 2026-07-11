package registry

import (
	"errors"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/promptpack"
)

type SubjectKind string

const (
	SubjectKindSite      SubjectKind = "site"
	SubjectKindConnector SubjectKind = "connector"
	SubjectKindAdapter   SubjectKind = "adapter"
)

func (kind SubjectKind) Valid() bool {
	return kind == SubjectKindSite || kind == SubjectKindConnector || kind == SubjectKindAdapter
}

type ProposalState string

const (
	StateDraft      ProposalState = "draft"
	StateVerified   ProposalState = "verified"
	StateRejected   ProposalState = "rejected"
	StateInstalled  ProposalState = "installed"
	StateSuperseded ProposalState = "superseded"
)

type CheckKind string

const (
	CheckSchema     CheckKind = "proposal.validate_schema"
	CheckFixtures   CheckKind = "proposal.replay_fixtures"
	CheckContracts  CheckKind = "proposal.run_contract_tests"
	CheckLiveProbe  CheckKind = "proposal.live_probe"
	CheckSecretScan CheckKind = "proposal.scan_secrets"
)

func (kind CheckKind) Valid() bool {
	switch kind {
	case CheckSchema, CheckFixtures, CheckContracts, CheckLiveProbe, CheckSecretScan:
		return true
	default:
		return false
	}
}

type EvidenceRef struct {
	Kind   string `json:"kind"`
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
}

type LiveAuthorization struct {
	Approved   bool   `json:"approved"`
	ApprovalID string `json:"approvalId"`
}

type VerificationCheck struct {
	Tool          CheckKind     `json:"tool"`
	Passed        bool          `json:"passed"`
	Evidence      []EvidenceRef `json:"evidence"`
	CompletedAt   string        `json:"completedAt"`
	Authorization string        `json:"authorizationId,omitempty"`
}

type Verification struct {
	SchemaVersion  string                          `json:"schemaVersion"`
	ProposalSHA256 string                          `json:"proposalSha256"`
	Checks         map[CheckKind]VerificationCheck `json:"checks"`
}

type ProposalDocument struct {
	SchemaVersion        string                   `json:"schemaVersion"`
	RequestID            string                   `json:"requestId"`
	Task                 promptpack.TaskKind      `json:"task"`
	SubjectID            string                   `json:"subjectId"`
	TargetURL            string                   `json:"targetUrl,omitempty"`
	FixturePaths         []string                 `json:"fixturePaths"`
	AllowedArtifactRoots []string                 `json:"allowedArtifactRoots"`
	Draft                promptpack.ProposalDraft `json:"draft"`
}

type Proposal struct {
	ID            string           `json:"id"`
	SubjectKind   SubjectKind      `json:"subjectKind"`
	SubjectID     string           `json:"subjectId"`
	Version       string           `json:"version"`
	State         ProposalState    `json:"state"`
	Document      ProposalDocument `json:"document"`
	Verification  Verification     `json:"verification"`
	ContentSHA256 string           `json:"contentSha256"`
	CreatedAt     string           `json:"createdAt"`
	VerifiedAt    string           `json:"verifiedAt,omitempty"`
}

type Installation struct {
	ID          string      `json:"id"`
	SubjectKind SubjectKind `json:"subjectKind"`
	SubjectID   string      `json:"subjectId"`
	Version     string      `json:"version"`
	ProposalID  string      `json:"proposalId"`
	ApprovalID  string      `json:"approvalId"`
	IsCurrent   bool        `json:"isCurrent"`
	InstalledAt string      `json:"installedAt"`
	ReplacedAt  string      `json:"replacedAt,omitempty"`
}

type ProposalDiff struct {
	SubjectKind     SubjectKind `json:"subjectKind"`
	SubjectID       string      `json:"subjectId"`
	CurrentVersion  string      `json:"currentVersion,omitempty"`
	ProposedVersion string      `json:"proposedVersion"`
	CurrentSHA256   string      `json:"currentSha256,omitempty"`
	ProposedSHA256  string      `json:"proposedSha256"`
	ArtifactPaths   []string    `json:"artifactPaths"`
	Changed         bool        `json:"changed"`
}

type CreateProposalInput struct {
	ID          string
	SubjectKind SubjectKind
	Version     string
	Request     promptpack.ProposalRequest
	Draft       promptpack.ProposalDraft
}

type CheckInput struct {
	Kind          CheckKind
	Passed        bool
	Evidence      []EvidenceRef
	Authorization *LiveAuthorization
}

type InstallInput struct {
	ProposalID string
	ApprovalID string
}

type RollbackInput struct {
	SubjectKind SubjectKind
	SubjectID   string
	ApprovalID  string
}

var (
	ErrProposalConflict     = errors.New("registry proposal conflict")
	ErrProposalState        = errors.New("registry proposal state conflict")
	ErrProposalUnverified   = errors.New("registry proposal is not verified")
	ErrVerificationEvidence = errors.New("invalid registry verification evidence")
	ErrNoRollback           = errors.New("no prior registry installation")
)
