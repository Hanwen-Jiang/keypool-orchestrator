package sinks

import (
	"encoding/json"
	"fmt"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/credentials"
)

func CredentialRecordFromNormalized(
	normalized credentials.NormalizedCredential,
) (CredentialRecord, error) {
	encoded, err := json.Marshal(normalized.Credential)
	if err != nil {
		return CredentialRecord{}, fmt.Errorf("encode normalized credential: %w", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(encoded, &payload); err != nil {
		return CredentialRecord{}, fmt.Errorf("decode normalized credential: %w", err)
	}
	if err := contracts.ValidateV1("upstream-credential", payload); err != nil {
		return CredentialRecord{}, fmt.Errorf("validate normalized credential: %w", err)
	}
	credential := normalized.Credential
	record := CredentialRecord{
		ID:                credential.CredentialID,
		DedupeKey:         normalized.DedupeKey,
		SiteID:            credential.SiteID,
		Protocol:          string(credential.Provenance.Protocol),
		Platform:          credential.Platform,
		APIBaseURL:        credential.APIBaseURL,
		SecretRef:         credential.SecretRef,
		Payload:           payload,
		SourceIdentityRef: credential.SourceIdentityRef,
		SourceJobID:       credential.Provenance.JobID,
		SourceAttemptID:   credential.Provenance.AttemptID,
		ProfileRevisionID: credential.Provenance.ProfileRevisionID,
	}
	if _, err := validateCredential(record); err != nil {
		return CredentialRecord{}, fmt.Errorf("validate outbox credential record: %w", err)
	}
	return record, nil
}
