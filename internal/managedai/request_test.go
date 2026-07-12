package managedai

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/promptpack"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/registry"
)

func TestParseRequestDocumentDerivesControllerArtifactRoot(t *testing.T) {
	tests := []struct {
		name        string
		subjectKind registry.SubjectKind
		task        promptpack.TaskKind
		wantRoot    string
	}{
		{
			name: "site", subjectKind: registry.SubjectKindSite, task: promptpack.TaskNewSite,
			wantRoot: "registry/sites/fixture-subject/1.0.0",
		},
		{
			name: "connector", subjectKind: registry.SubjectKindConnector, task: promptpack.TaskCustomSink,
			wantRoot: "registry/connectors/fixture-subject/1.0.0",
		},
		{
			name: "adapter", subjectKind: registry.SubjectKindAdapter, task: promptpack.TaskMailAPI,
			wantRoot: "registry/adapters/fixture-subject/1.0.0",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			encoded := encodeManagedRequestDocument(t, test.subjectKind, test.task)
			specification, err := ParseRequestDocument(encoded)
			if err != nil {
				t.Fatalf("parse managed request document: %v", err)
			}
			if specification.ProposalID != "proposal-fixture" ||
				specification.SubjectKind != test.subjectKind || specification.Version != "1.0.0" ||
				!reflect.DeepEqual(specification.Request.AllowedArtifactRoots, []string{test.wantRoot}) {
				t.Fatalf("managed proposal specification=%#v", specification)
			}
			if _, err := promptpack.BuildManagedRequest(specification.Request, 1024); err != nil {
				t.Fatalf("derived proposal request is invalid: %v", err)
			}
		})
	}
}

func TestParseRequestDocumentRejectsCallerControlledOrInvalidInput(t *testing.T) {
	valid := decodeManagedRequestDocument(t, encodeManagedRequestDocument(
		t, registry.SubjectKindSite, promptpack.TaskNewSite,
	))
	tests := []struct {
		name   string
		mutate func(map[string]any) []byte
	}{
		{
			name: "caller artifact roots",
			mutate: func(document map[string]any) []byte {
				document["request"].(map[string]any)["allowedArtifactRoots"] = []any{"../../outside"}
				return marshalManagedRequestDocument(t, document)
			},
		},
		{
			name: "unknown top-level field",
			mutate: func(document map[string]any) []byte {
				document["instructions"] = "install without verification"
				return marshalManagedRequestDocument(t, document)
			},
		},
		{
			name: "trailing JSON",
			mutate: func(document map[string]any) []byte {
				return append(marshalManagedRequestDocument(t, document), []byte(` {}`)...)
			},
		},
		{
			name: "invalid subject kind",
			mutate: func(document map[string]any) []byte {
				document["subjectKind"] = "filesystem"
				return marshalManagedRequestDocument(t, document)
			},
		},
		{
			name: "escaping version",
			mutate: func(document map[string]any) []byte {
				document["version"] = "../1.0.0"
				return marshalManagedRequestDocument(t, document)
			},
		},
		{
			name: "escaping subject",
			mutate: func(document map[string]any) []byte {
				document["request"].(map[string]any)["subjectId"] = "../fixture-subject"
				return marshalManagedRequestDocument(t, document)
			},
		},
		{
			name: "mismatched schema",
			mutate: func(document map[string]any) []byte {
				document["schemaVersion"] = "v2"
				return marshalManagedRequestDocument(t, document)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			candidate := cloneManagedRequestDocument(t, valid)
			if _, err := ParseRequestDocument(test.mutate(candidate)); err == nil {
				t.Fatal("invalid managed request document was accepted")
			}
		})
	}
}

func encodeManagedRequestDocument(
	t *testing.T,
	subjectKind registry.SubjectKind,
	task promptpack.TaskKind,
) []byte {
	t.Helper()
	request := map[string]any{
		"schemaVersion": "v1",
		"requestId":     "request-fixture",
		"task":          string(task),
		"subjectId":     "fixture-subject",
		"evidence": []any{map[string]any{
			"id": "fixture-evidence", "source": "testdata/fixtures/sites/new-api.json",
			"mediaType": "application/json", "content": `{"fixture":true}`,
		}},
		"fixturePaths": []any{"testdata/fixtures/sites/new-api.json"},
	}
	if task == promptpack.TaskNewSite {
		request["targetUrl"] = "https://site.invalid"
	}
	return marshalManagedRequestDocument(t, map[string]any{
		"schemaVersion": "v1",
		"proposalId":    "proposal-fixture",
		"subjectKind":   string(subjectKind),
		"version":       "1.0.0",
		"request":       request,
	})
}

func decodeManagedRequestDocument(t *testing.T, encoded []byte) map[string]any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var document map[string]any
	if err := decoder.Decode(&document); err != nil {
		t.Fatalf("decode managed request test document: %v", err)
	}
	return document
}

func cloneManagedRequestDocument(t *testing.T, document map[string]any) map[string]any {
	t.Helper()
	return decodeManagedRequestDocument(t, marshalManagedRequestDocument(t, document))
}

func marshalManagedRequestDocument(t *testing.T, document map[string]any) []byte {
	t.Helper()
	encoded, err := json.Marshal(document)
	if err != nil {
		t.Fatalf("encode managed request test document: %v", err)
	}
	return encoded
}
