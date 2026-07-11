package registry

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/promptpack"
)

var registryIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

type ServiceOptions struct {
	Now   func() time.Time
	NewID func() string
}

type Service struct {
	database *sql.DB
	now      func() time.Time
	newID    func() (string, error)
}

func NewService(databaseHandle *sql.DB, options ServiceOptions) *Service {
	now := options.Now
	if now == nil {
		now = time.Now
	}
	var newID func() (string, error)
	if options.NewID == nil {
		newID = randomInstallationID
	} else {
		newID = func() (string, error) { return options.NewID(), nil }
	}
	return &Service{database: databaseHandle, now: now, newID: newID}
}

func (service *Service) Create(ctx context.Context, input CreateProposalInput) (Proposal, error) {
	if service == nil || service.database == nil {
		return Proposal{}, fmt.Errorf("registry database is required")
	}
	if !registryIDPattern.MatchString(input.ID) || !input.SubjectKind.Valid() ||
		strings.TrimSpace(input.Version) == "" || len(input.Version) > 64 {
		return Proposal{}, fmt.Errorf("registry proposal identity, subject kind, and version are required")
	}
	encodedDraft, err := json.Marshal(input.Draft)
	if err != nil {
		return Proposal{}, fmt.Errorf("encode proposal draft: %w", err)
	}
	canonicalDraft, err := promptpack.ParseProposalDraft(input.Request, encodedDraft)
	if err != nil {
		return Proposal{}, fmt.Errorf("validate proposal draft: %w", err)
	}
	if canonicalDraft.SubjectID != input.Request.SubjectID {
		return Proposal{}, fmt.Errorf("proposal subject does not match request")
	}
	document := ProposalDocument{
		SchemaVersion: "v1", RequestID: input.Request.RequestID, Task: input.Request.Task,
		SubjectID: input.Request.SubjectID, TargetURL: input.Request.TargetURL,
		FixturePaths:         append([]string(nil), input.Request.FixturePaths...),
		AllowedArtifactRoots: append([]string(nil), input.Request.AllowedArtifactRoots...),
		Draft:                canonicalDraft,
	}
	if _, err := validateInstallableDocument(input.SubjectKind, document.SubjectID, input.Version, document); err != nil {
		return Proposal{}, err
	}
	proposalJSON, err := json.Marshal(document)
	if err != nil {
		return Proposal{}, fmt.Errorf("encode registry proposal: %w", err)
	}
	digest := sha256.Sum256(proposalJSON)
	contentHash := hex.EncodeToString(digest[:])
	verification := Verification{
		SchemaVersion: "v1", ProposalSHA256: contentHash,
		Checks: map[CheckKind]VerificationCheck{},
	}
	verificationJSON, err := json.Marshal(verification)
	if err != nil {
		return Proposal{}, fmt.Errorf("encode initial proposal verification: %w", err)
	}
	createdAt := service.now().UTC().Format(time.RFC3339Nano)

	var stored Proposal
	err = database.WithTx(ctx, service.database, func(transaction database.Tx) error {
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO registry_proposals
				(id, subject_kind, subject_id, version, state, proposal_json,
				 verification_json, content_sha256, created_at)
			VALUES (?, ?, ?, ?, 'draft', ?, ?, ?, ?)
			ON CONFLICT(subject_kind, subject_id, version) DO NOTHING`,
			input.ID, input.SubjectKind, document.SubjectID, input.Version,
			string(proposalJSON), string(verificationJSON), contentHash, createdAt,
		); err != nil {
			return fmt.Errorf("insert registry proposal: %w", err)
		}
		if err := scanProposal(transaction.QueryRowContext(ctx, `
			SELECT id, subject_kind, subject_id, version, state, proposal_json,
			       verification_json, content_sha256, created_at, verified_at
			FROM registry_proposals
			WHERE subject_kind = ? AND subject_id = ? AND version = ?`,
			input.SubjectKind, document.SubjectID, input.Version,
		), &stored); err != nil {
			return fmt.Errorf("load registry proposal: %w", err)
		}
		if stored.ID != input.ID || stored.ContentSHA256 != contentHash {
			return fmt.Errorf("%w for %s/%s version %s", ErrProposalConflict, input.SubjectKind, document.SubjectID, input.Version)
		}
		return nil
	})
	if err != nil {
		return Proposal{}, err
	}
	return stored, nil
}

func (service *Service) GetProposal(ctx context.Context, proposalID string) (Proposal, error) {
	if !registryIDPattern.MatchString(proposalID) {
		return Proposal{}, fmt.Errorf("registry proposal ID is invalid")
	}
	var proposal Proposal
	if err := scanProposal(service.database.QueryRowContext(ctx, `
		SELECT id, subject_kind, subject_id, version, state, proposal_json,
		       verification_json, content_sha256, created_at, verified_at
		FROM registry_proposals WHERE id = ?`, proposalID), &proposal); err != nil {
		return Proposal{}, fmt.Errorf("get registry proposal %q: %w", proposalID, err)
	}
	return proposal, nil
}

func (service *Service) ShowDiff(ctx context.Context, proposalID string) (ProposalDiff, error) {
	proposal, err := service.GetProposal(ctx, proposalID)
	if err != nil {
		return ProposalDiff{}, err
	}
	diff := ProposalDiff{
		SubjectKind: proposal.SubjectKind, SubjectID: proposal.SubjectID,
		ProposedVersion: proposal.Version, ProposedSHA256: proposal.ContentSHA256,
		Changed: true,
	}
	for _, artifact := range proposal.Document.Draft.Artifacts {
		diff.ArtifactPaths = append(diff.ArtifactPaths, artifact.Path)
	}
	sort.Strings(diff.ArtifactPaths)
	current, err := service.CurrentInstallation(ctx, proposal.SubjectKind, proposal.SubjectID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return diff, nil
		}
		return ProposalDiff{}, err
	}
	currentProposal, err := service.GetProposal(ctx, current.ProposalID)
	if err != nil {
		return ProposalDiff{}, err
	}
	diff.CurrentVersion = current.Version
	diff.CurrentSHA256 = currentProposal.ContentSHA256
	diff.Changed = diff.CurrentSHA256 != diff.ProposedSHA256
	return diff, nil
}

type rowScanner interface {
	Scan(...any) error
}

func scanProposal(row rowScanner, proposal *Proposal) error {
	var subjectKind, state, proposalJSON, verificationJSON string
	var verifiedAt sql.NullString
	if err := row.Scan(
		&proposal.ID, &subjectKind, &proposal.SubjectID, &proposal.Version, &state,
		&proposalJSON, &verificationJSON, &proposal.ContentSHA256, &proposal.CreatedAt, &verifiedAt,
	); err != nil {
		return err
	}
	proposal.SubjectKind = SubjectKind(subjectKind)
	proposal.State = ProposalState(state)
	proposal.VerifiedAt = verifiedAt.String
	if err := json.Unmarshal([]byte(proposalJSON), &proposal.Document); err != nil {
		return fmt.Errorf("decode stored proposal document: %w", err)
	}
	if err := json.Unmarshal([]byte(verificationJSON), &proposal.Verification); err != nil {
		return fmt.Errorf("decode stored proposal verification: %w", err)
	}
	if proposal.Verification.Checks == nil {
		proposal.Verification.Checks = map[CheckKind]VerificationCheck{}
	}
	return nil
}

func randomInstallationID() (string, error) {
	value := make([]byte, 16)
	if _, err := rand.Read(value); err != nil {
		return "", fmt.Errorf("generate registry installation ID: %w", err)
	}
	return "installation-" + hex.EncodeToString(value), nil
}
