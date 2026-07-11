package sinks

import (
	"reflect"
	"strings"
	"testing"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/credentials"
)

func TestCredentialRecordFromNormalizedPreservesTypedContract(t *testing.T) {
	normalized := credentials.NormalizedCredential{
		DedupeKey: strings.Repeat("a", 64),
		Credential: credentials.UpstreamCredential{
			SchemaVersion:     "v1",
			CredentialID:      "credential-normalized-fixture",
			SiteID:            "site-fixture",
			APIBaseURL:        "https://api.site.invalid/v1",
			SecretRef:         "env://EXAMPLE_UPSTREAM_KEY",
			Platform:          "openai",
			ProtocolHints:     []string{"openai-compatible"},
			UpstreamGroup:     &credentials.UpstreamGroup{ID: "group-main", Name: "Main"},
			Models:            []string{"fixture-model"},
			SourceIdentityRef: "identity-fixture",
			Provenance: credentials.Provenance{
				JobID:             "job-fixture",
				AttemptID:         "attempt-fixture",
				ProfileRevisionID: "profile-fixture",
				Protocol:          credentials.ProtocolMailRegister,
				SiteVersion:       "1.0.0",
				ConnectorVersions: map[string]string{"site": "1.0.0"},
				InputHashes:       map[string]string{"workerResult": strings.Repeat("b", 64)},
				AcquiredAt:        "2026-07-11T18:00:00Z",
			},
		},
	}

	record, err := CredentialRecordFromNormalized(normalized)
	if err != nil {
		t.Fatalf("convert normalized credential: %v", err)
	}
	if record.ID != normalized.Credential.CredentialID ||
		record.DedupeKey != normalized.DedupeKey ||
		record.Protocol != string(credentials.ProtocolMailRegister) ||
		record.SourceJobID != "job-fixture" ||
		record.SourceAttemptID != "attempt-fixture" ||
		record.ProfileRevisionID != "profile-fixture" {
		t.Fatalf("normalized outbox record=%#v", record)
	}
	if record.Payload["credentialId"] != normalized.Credential.CredentialID ||
		!reflect.DeepEqual(record.Payload["models"], []any{"fixture-model"}) {
		t.Fatalf("normalized payload=%#v", record.Payload)
	}
}
