package credentials

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
)

var normalizationTime = time.Date(2026, 7, 11, 18, 0, 0, 0, time.UTC)

func TestNormalizeWorkerResultsUsesOneCredentialContract(t *testing.T) {
	secretRef := writeNormalizationSecret(t, 0o600)
	nodeResult := map[string]any{
		"status": "succeeded",
		"outputs": []any{map[string]any{
			"kind": "upstream-key-candidates",
			"candidates": []any{map[string]any{
				"candidateId": "fixture-site-group-main",
				"siteId":      "fixture-site",
				"groupId":     "group-main",
				"groupName":   "Main",
				"platform":    "openai",
				"apiBaseURL":  "https://api.fixture-site.invalid/v1",
				"secretRef":   secretRef,
			}},
		}},
	}
	pythonResult := map[string]any{
		"status": "succeeded",
		"outputs": []any{map[string]any{
			"kind":      "site-key-candidate",
			"siteId":    "fixture-site",
			"family":    "new-api",
			"keyId":     "key-fixture",
			"groupId":   "group-main",
			"secretRef": secretRef,
			"models":    []any{"fixture-model"},
			"balance":   12.5,
			"keyHealth": true,
		}},
	}

	node, err := NormalizeWorkerResult(nodeResult, NormalizeOptions{
		Protocol:          ProtocolGHSession,
		JobID:             "job-node-fixture",
		AttemptID:         "attempt-node-fixture",
		ProfileRevisionID: "profile-fixture",
		SourceIdentityRef: "identity-fixture",
		SiteVersion:       "1.0.0",
		ConnectorVersions: map[string]string{"github-node": "0.2.0"},
		ProtocolHints:     []string{"openai-compatible"},
		Models:            []string{"fixture-model"},
		Balance:           &Balance{Amount: 12.5, Currency: "USD"},
		BalanceCurrency:   "USD",
		AcquiredAt:        normalizationTime,
	})
	if err != nil {
		t.Fatalf("normalize Node result: %v", err)
	}
	python, err := NormalizeWorkerResult(pythonResult, NormalizeOptions{
		Protocol:          ProtocolMailRegister,
		JobID:             "job-python-fixture",
		AttemptID:         "attempt-python-fixture",
		ProfileRevisionID: "profile-fixture",
		SourceIdentityRef: "identity-fixture",
		SiteVersion:       "1.0.0",
		ConnectorVersions: map[string]string{"compatibility-python": "0.3.0"},
		APIBaseURL:        "https://api.fixture-site.invalid/v1",
		Platform:          "openai",
		ProtocolHints:     []string{"openai-compatible"},
		GroupNames:        map[string]string{"group-main": "Main"},
		BalanceCurrency:   "USD",
		AcquiredAt:        normalizationTime,
	})
	if err != nil {
		t.Fatalf("normalize Python result: %v", err)
	}
	if len(node) != 1 || len(python) != 1 {
		t.Fatalf("normalized counts node=%d python=%d", len(node), len(python))
	}

	assertCredentialSchema(t, node[0].Credential)
	assertCredentialSchema(t, python[0].Credential)
	if node[0].DedupeKey != python[0].DedupeKey || node[0].Credential.CredentialID != python[0].Credential.CredentialID {
		t.Fatalf("cross-protocol identity drift node=%#v python=%#v", node[0], python[0])
	}
	if !reflect.DeepEqual(node[0].Credential.UpstreamGroup, python[0].Credential.UpstreamGroup) {
		t.Fatalf("group drift node=%#v python=%#v", node[0].Credential.UpstreamGroup, python[0].Credential.UpstreamGroup)
	}
	for _, credential := range []UpstreamCredential{node[0].Credential, python[0].Credential} {
		if credential.SiteID != "fixture-site" ||
			credential.APIBaseURL != "https://api.fixture-site.invalid/v1" ||
			credential.Platform != "openai" ||
			!reflect.DeepEqual(credential.Models, []string{"fixture-model"}) ||
			credential.Balance == nil || credential.Balance.Amount != 12.5 {
			t.Fatalf("unexpected normalized credential: %#v", credential)
		}
		encoded, err := json.Marshal(credential)
		if err != nil {
			t.Fatalf("encode normalized credential: %v", err)
		}
		if strings.Contains(string(encoded), "FIXTURE_NORMALIZATION_KEY") {
			t.Fatal("normalized credential contains secret material")
		}
	}
	if node[0].Credential.Provenance.Protocol != ProtocolGHSession ||
		python[0].Credential.Provenance.Protocol != ProtocolMailRegister {
		t.Fatalf("protocol provenance node=%#v python=%#v", node[0], python[0])
	}
	if len(node[0].Credential.Provenance.InputHashes) < 2 ||
		len(python[0].Credential.Provenance.InputHashes) < 2 {
		t.Fatalf("missing provenance hashes node=%#v python=%#v", node[0], python[0])
	}
}

func TestNormalizeWorkerResultRejectsWorldReadableSecret(t *testing.T) {
	secretRef := writeNormalizationSecret(t, 0o644)
	result := map[string]any{
		"status": "succeeded",
		"outputs": []any{map[string]any{
			"kind":      "site-key-candidate",
			"siteId":    "fixture-site",
			"groupId":   "group-main",
			"secretRef": secretRef,
		}},
	}
	_, err := NormalizeWorkerResult(result, NormalizeOptions{
		Protocol:          ProtocolMailRegister,
		JobID:             "job-python-fixture",
		AttemptID:         "attempt-python-fixture",
		ProfileRevisionID: "profile-fixture",
		SourceIdentityRef: "identity-fixture",
		SiteVersion:       "1.0.0",
		ConnectorVersions: map[string]string{"compatibility-python": "0.3.0"},
		APIBaseURL:        "https://api.fixture-site.invalid/v1",
		Platform:          "openai",
		AcquiredAt:        normalizationTime,
	})
	if err == nil || !strings.Contains(err.Error(), "owner-only") {
		t.Fatalf("world-readable secret error=%v", err)
	}
}

func TestNormalizeWorkerResultPreservesExplicitEmptyProbeValues(t *testing.T) {
	secretRef := writeNormalizationSecret(t, 0o600)
	result := map[string]any{
		"status": "succeeded",
		"outputs": []any{map[string]any{
			"kind":      "site-key-candidate",
			"siteId":    "fixture-site",
			"groupId":   "group-main",
			"secretRef": secretRef,
			"models":    []any{},
			"balance":   nil,
		}},
	}
	normalized, err := NormalizeWorkerResult(result, NormalizeOptions{
		Protocol:          ProtocolMailRegister,
		JobID:             "job-python-empty-probe",
		AttemptID:         "attempt-python-empty-probe",
		ProfileRevisionID: "profile-fixture",
		SourceIdentityRef: "identity-fixture",
		SiteVersion:       "1.0.0",
		ConnectorVersions: map[string]string{"compatibility-python": "0.3.0"},
		APIBaseURL:        "https://api.fixture-site.invalid/v1",
		Platform:          "openai",
		Models:            []string{"must-not-be-invented"},
		Balance:           &Balance{Amount: 99, Currency: "USD"},
		AcquiredAt:        normalizationTime,
	})
	if err != nil {
		t.Fatalf("normalize explicit empty probes: %v", err)
	}
	if len(normalized) != 1 || len(normalized[0].Credential.Models) != 0 || normalized[0].Credential.Balance != nil {
		t.Fatalf("explicit empty probes were overwritten: %#v", normalized)
	}
}

func assertCredentialSchema(t *testing.T, credential UpstreamCredential) {
	t.Helper()
	encoded, err := json.Marshal(credential)
	if err != nil {
		t.Fatalf("encode credential schema document: %v", err)
	}
	var document any
	if err := json.Unmarshal(encoded, &document); err != nil {
		t.Fatalf("decode credential schema document: %v", err)
	}
	if err := contracts.ValidateV1("upstream-credential", document); err != nil {
		t.Fatalf("normalized credential schema: %v", err)
	}
}

func writeNormalizationSecret(t *testing.T, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "upstream.secret")
	if err := os.WriteFile(path, []byte("FIXTURE_NORMALIZATION_KEY\n"), mode); err != nil {
		t.Fatalf("write normalization secret: %v", err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod normalization secret: %v", err)
	}
	return "file://" + path
}
