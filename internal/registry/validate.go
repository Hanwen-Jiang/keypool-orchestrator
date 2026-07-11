package registry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

var requiredChecks = []CheckKind{CheckSchema, CheckFixtures, CheckContracts, CheckSecretScan}

func (service *Service) RecordCheck(ctx context.Context, proposalID string, input CheckInput) (Proposal, error) {
	check, err := service.newVerificationCheck(input)
	if err != nil {
		return Proposal{}, err
	}
	var updated Proposal
	err = database.WithTx(ctx, service.database, func(transaction database.Tx) error {
		var current Proposal
		if err := scanProposal(transaction.QueryRowContext(ctx, `
			SELECT id, subject_kind, subject_id, version, state, proposal_json,
			       verification_json, content_sha256, created_at, verified_at
			FROM registry_proposals WHERE id = ?`, proposalID), &current); err != nil {
			return fmt.Errorf("load proposal for verification: %w", err)
		}
		if current.State != StateDraft {
			return fmt.Errorf("%w: proposal %q is %s", ErrProposalState, proposalID, current.State)
		}
		if current.Verification.SchemaVersion != "v1" ||
			current.Verification.ProposalSHA256 != current.ContentSHA256 {
			return fmt.Errorf("%w: stored verification does not bind proposal content", ErrVerificationEvidence)
		}
		current.Verification.Checks[input.Kind] = check
		verificationJSON, err := json.Marshal(current.Verification)
		if err != nil {
			return fmt.Errorf("encode proposal verification: %w", err)
		}
		targetState := StateDraft
		var verifiedAt any
		if verificationComplete(current.Verification) {
			targetState = StateVerified
			verifiedAt = check.CompletedAt
		}
		result, err := transaction.ExecContext(ctx, `
			UPDATE registry_proposals
			SET state = ?, verification_json = ?, verified_at = ?
			WHERE id = ? AND state = 'draft' AND content_sha256 = ?`,
			targetState, string(verificationJSON), verifiedAt, proposalID, current.ContentSHA256,
		)
		if err != nil {
			return fmt.Errorf("record proposal verification: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("count proposal verification update: %w", err)
		}
		if affected != 1 {
			return fmt.Errorf("%w: proposal %q changed concurrently", ErrProposalState, proposalID)
		}
		if err := scanProposal(transaction.QueryRowContext(ctx, `
			SELECT id, subject_kind, subject_id, version, state, proposal_json,
			       verification_json, content_sha256, created_at, verified_at
			FROM registry_proposals WHERE id = ?`, proposalID), &updated); err != nil {
			return fmt.Errorf("load verified proposal: %w", err)
		}
		return nil
	})
	if err != nil {
		return Proposal{}, err
	}
	return updated, nil
}

func (service *Service) newVerificationCheck(input CheckInput) (VerificationCheck, error) {
	if !input.Kind.Valid() || len(input.Evidence) == 0 {
		return VerificationCheck{}, fmt.Errorf("%w: fixed check kind and hash evidence are required", ErrVerificationEvidence)
	}
	evidence := append([]EvidenceRef(nil), input.Evidence...)
	sort.Slice(evidence, func(left, right int) bool {
		if evidence[left].Kind != evidence[right].Kind {
			return evidence[left].Kind < evidence[right].Kind
		}
		return evidence[left].Name < evidence[right].Name
	})
	seen := make(map[string]struct{}, len(evidence))
	for _, item := range evidence {
		if strings.TrimSpace(item.Kind) == "" || strings.TrimSpace(item.Name) == "" ||
			len(item.Kind) > 128 || len(item.Name) > 512 || !validSHA256(item.SHA256) {
			return VerificationCheck{}, fmt.Errorf("%w: evidence references require names and SHA-256", ErrVerificationEvidence)
		}
		key := item.Kind + "\x00" + item.Name
		if _, duplicate := seen[key]; duplicate {
			return VerificationCheck{}, fmt.Errorf("%w: duplicate evidence reference", ErrVerificationEvidence)
		}
		seen[key] = struct{}{}
	}
	authorizationID := ""
	if input.Kind == CheckLiveProbe {
		if input.Authorization == nil || !input.Authorization.Approved ||
			!registryIDPattern.MatchString(input.Authorization.ApprovalID) {
			return VerificationCheck{}, fmt.Errorf("%w: live probe requires explicit authorization", ErrVerificationEvidence)
		}
		authorizationID = input.Authorization.ApprovalID
	} else if input.Authorization != nil {
		return VerificationCheck{}, fmt.Errorf("%w: authorization applies only to live probes", ErrVerificationEvidence)
	}
	return VerificationCheck{
		Tool: input.Kind, Passed: input.Passed, Evidence: evidence,
		CompletedAt: service.now().UTC().Format(time.RFC3339Nano), Authorization: authorizationID,
	}, nil
}

func verificationComplete(verification Verification) bool {
	for _, kind := range requiredChecks {
		check, exists := verification.Checks[kind]
		if !exists || !check.Passed || check.Tool != kind || len(check.Evidence) == 0 {
			return false
		}
	}
	if live, exists := verification.Checks[CheckLiveProbe]; exists {
		return live.Passed && live.Authorization != ""
	}
	return true
}

type installPayload struct {
	manifestJSON  string
	connectorKind string
}

func validateInstallableDocument(
	subjectKind SubjectKind,
	subjectID string,
	version string,
	document ProposalDocument,
) (installPayload, error) {
	if document.SchemaVersion != "v1" || document.SubjectID != subjectID ||
		document.Draft.SubjectID != subjectID {
		return installPayload{}, fmt.Errorf("registry proposal subject metadata does not match")
	}
	if subjectKind == SubjectKindAdapter {
		language := ""
		sourceCount := 0
		testCount := 0
		for _, artifact := range document.Draft.Artifacts {
			artifactLanguage, ok := registryAdapterLanguage(artifact.Path)
			if !ok || (artifact.Kind != "adapter-source" && artifact.Kind != "adapter-test") {
				return installPayload{}, fmt.Errorf("adapter proposal contains unsupported artifact %q", artifact.Path)
			}
			if language != "" && language != artifactLanguage {
				return installPayload{}, fmt.Errorf("adapter proposal mixes implementation languages")
			}
			language = artifactLanguage
			if artifact.Kind == "adapter-source" {
				sourceCount++
			} else {
				testCount++
			}
		}
		if language == "" || sourceCount == 0 || sourceCount != testCount {
			return installPayload{}, fmt.Errorf("adapter proposal requires matching source and test artifacts")
		}
		return installPayload{}, nil
	}
	wantKind := "site-manifest"
	schemaName := "site-manifest"
	identityField := "siteId"
	if subjectKind == SubjectKindConnector {
		wantKind = "connector-manifest"
		schemaName = "connector-manifest"
		identityField = "connectorId"
	}
	var artifactContent string
	for _, artifact := range document.Draft.Artifacts {
		if artifact.Kind != wantKind {
			continue
		}
		if artifactContent != "" {
			return installPayload{}, fmt.Errorf("registry proposal contains multiple %s artifacts", wantKind)
		}
		artifactContent = artifact.Content
	}
	if artifactContent == "" {
		return installPayload{}, fmt.Errorf("registry proposal requires one %s artifact", wantKind)
	}
	var manifest map[string]any
	if err := json.Unmarshal([]byte(artifactContent), &manifest); err != nil {
		return installPayload{}, fmt.Errorf("decode proposed %s: %w", wantKind, err)
	}
	if err := contracts.ValidateV1(schemaName, manifest); err != nil {
		return installPayload{}, err
	}
	manifestSubject, _ := manifest[identityField].(string)
	manifestVersion, _ := manifest["version"].(string)
	if manifestSubject != subjectID || manifestVersion != version {
		return installPayload{}, fmt.Errorf("proposed %s identity/version does not match registry subject", wantKind)
	}
	canonical, err := json.Marshal(manifest)
	if err != nil {
		return installPayload{}, fmt.Errorf("encode proposed %s: %w", wantKind, err)
	}
	payload := installPayload{manifestJSON: string(canonical)}
	if subjectKind == SubjectKindConnector {
		payload.connectorKind, _ = manifest["kind"].(string)
	}
	return payload, nil
}

func registryAdapterLanguage(artifactPath string) (string, bool) {
	switch path.Ext(artifactPath) {
	case ".go":
		return "go", true
	case ".js":
		return "javascript", true
	case ".py":
		return "python", true
	default:
		return "", false
	}
}

func validSHA256(value string) bool {
	if len(value) != 64 || strings.Trim(value, "0123456789abcdef") != "" {
		return false
	}
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size
}
