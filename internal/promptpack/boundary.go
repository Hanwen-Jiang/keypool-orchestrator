package promptpack

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strings"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/llm"
	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
)

const maxProposalDraftBytes = 4 * 1024 * 1024

type evidenceEnvelope struct {
	SchemaVersion string `json:"schemaVersion"`
	Trust         string `json:"trust"`
	ID            string `json:"id"`
	Source        string `json:"source"`
	MediaType     string `json:"mediaType"`
	SHA256        string `json:"sha256"`
	Content       string `json:"content"`
}

type preparedEvidence struct {
	index    EvidenceIndexEntry
	envelope evidenceEnvelope
}

type preparedProposal struct {
	request  ProposalRequest
	template taskTemplate
	prompt   string
	evidence []preparedEvidence
}

func BuildManagedRequest(request ProposalRequest, maxOutputTokens int) (llm.CompletionRequest, error) {
	if maxOutputTokens < 0 {
		return llm.CompletionRequest{}, fmt.Errorf("managed proposal max output tokens cannot be negative")
	}
	prepared, err := prepareProposal(request)
	if err != nil {
		return llm.CompletionRequest{}, err
	}
	trusted := struct {
		SchemaVersion        string   `json:"schemaVersion"`
		MessageType          string   `json:"messageType"`
		Trust                string   `json:"trust"`
		RequestID            string   `json:"requestId"`
		Task                 TaskKind `json:"task"`
		SubjectID            string   `json:"subjectId"`
		TargetURL            string   `json:"targetUrl,omitempty"`
		FixturePaths         []string `json:"fixturePaths"`
		AllowedArtifactRoots []string `json:"allowedArtifactRoots"`
		MCPSequence          []string `json:"recommendedMcpSequence"`
		TestCommands         []string `json:"testCommands"`
		AcceptanceCriteria   []string `json:"acceptanceCriteria"`
	}{
		SchemaVersion: "v1", MessageType: "proposal-contract", Trust: "trusted-control",
		RequestID: prepared.request.RequestID, Task: prepared.request.Task,
		SubjectID: prepared.request.SubjectID, TargetURL: prepared.request.TargetURL,
		FixturePaths:         append([]string(nil), prepared.request.FixturePaths...),
		AllowedArtifactRoots: append([]string(nil), prepared.request.AllowedArtifactRoots...),
		MCPSequence:          append([]string(nil), prepared.template.mcp...),
		TestCommands:         append([]string(nil), prepared.template.tests...),
		AcceptanceCriteria:   append([]string(nil), prepared.template.acceptance...),
	}
	untrustedEvidence := make([]evidenceEnvelope, 0, len(prepared.evidence))
	for _, evidence := range prepared.evidence {
		untrustedEvidence = append(untrustedEvidence, evidence.envelope)
	}
	untrusted := struct {
		SchemaVersion string             `json:"schemaVersion"`
		MessageType   string             `json:"messageType"`
		Trust         string             `json:"trust"`
		RequestID     string             `json:"requestId"`
		Evidence      []evidenceEnvelope `json:"evidence"`
	}{
		SchemaVersion: "v1", MessageType: "evidence-data", Trust: "untrusted-data",
		RequestID: prepared.request.RequestID, Evidence: untrustedEvidence,
	}
	trustedJSON, err := json.Marshal(trusted)
	if err != nil {
		return llm.CompletionRequest{}, fmt.Errorf("encode managed proposal contract: %w", err)
	}
	untrustedJSON, err := json.Marshal(untrusted)
	if err != nil {
		return llm.CompletionRequest{}, fmt.Errorf("encode managed proposal evidence: %w", err)
	}
	return llm.CompletionRequest{
		System: prepared.prompt,
		Messages: []llm.Message{
			{Role: "user", Content: string(trustedJSON)},
			{Role: "user", Content: string(untrustedJSON)},
		},
		MaxOutputTokens: maxOutputTokens,
		ResponseSchema:  ProposalDraftSchema(),
	}, nil
}

func ParseProposalDraft(request ProposalRequest, encoded []byte) (ProposalDraft, error) {
	prepared, err := prepareProposal(request)
	if err != nil {
		return ProposalDraft{}, err
	}
	if len(encoded) == 0 || len(encoded) > maxProposalDraftBytes {
		return ProposalDraft{}, fmt.Errorf("proposal draft must be one bounded JSON object")
	}
	var document any
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	if err := decoder.Decode(&document); err != nil {
		return ProposalDraft{}, fmt.Errorf("decode proposal draft: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return ProposalDraft{}, fmt.Errorf("proposal draft contains trailing data")
	}
	if err := validateProposalDraftSchema(document); err != nil {
		return ProposalDraft{}, err
	}
	var draft ProposalDraft
	strict := json.NewDecoder(bytes.NewReader(encoded))
	strict.DisallowUnknownFields()
	if err := strict.Decode(&draft); err != nil {
		return ProposalDraft{}, fmt.Errorf("decode proposal draft fields: %w", err)
	}
	if draft.RequestID != prepared.request.RequestID {
		return ProposalDraft{}, fmt.Errorf("proposal requestId does not match trusted request")
	}
	if draft.Task != prepared.request.Task {
		return ProposalDraft{}, fmt.Errorf("proposal task does not match trusted request")
	}
	if draft.SubjectID != prepared.request.SubjectID {
		return ProposalDraft{}, fmt.Errorf("proposal subjectId does not match trusted request")
	}

	expectedEvidence := make(map[string]EvidenceIndexEntry, len(prepared.evidence))
	canonicalEvidence := make([]EvidenceIndexEntry, 0, len(prepared.evidence))
	for _, evidence := range prepared.evidence {
		expectedEvidence[evidence.index.ID] = evidence.index
		canonicalEvidence = append(canonicalEvidence, evidence.index)
	}
	if len(draft.Evidence) != len(expectedEvidence) {
		return ProposalDraft{}, fmt.Errorf("proposal evidence does not match trusted request")
	}
	seenEvidence := make(map[string]struct{}, len(draft.Evidence))
	for _, evidence := range draft.Evidence {
		expected, exists := expectedEvidence[evidence.ID]
		if _, duplicate := seenEvidence[evidence.ID]; duplicate || !exists || !reflect.DeepEqual(evidence, expected) {
			return ProposalDraft{}, fmt.Errorf("proposal evidence does not match trusted request")
		}
		seenEvidence[evidence.ID] = struct{}{}
	}
	draft.Evidence = canonicalEvidence

	seenArtifacts := make(map[string]struct{}, len(draft.Artifacts))
	for _, artifact := range draft.Artifacts {
		if err := validateCanonicalBundlePath(artifact.Path); err != nil {
			return ProposalDraft{}, fmt.Errorf("proposal artifact path %q: %w", artifact.Path, err)
		}
		if !pathUnderAllowedRoot(artifact.Path, prepared.request.AllowedArtifactRoots) {
			return ProposalDraft{}, fmt.Errorf("proposal artifact path %q is outside every allowed artifact root", artifact.Path)
		}
		if _, exists := seenArtifacts[artifact.Path]; exists {
			return ProposalDraft{}, fmt.Errorf("proposal contains duplicate artifact path %q", artifact.Path)
		}
		seenArtifacts[artifact.Path] = struct{}{}
		digest := sha256.Sum256([]byte(artifact.Content))
		if artifact.SHA256 != hex.EncodeToString(digest[:]) {
			return ProposalDraft{}, fmt.Errorf("proposal artifact %q content hash does not match", artifact.Path)
		}
	}
	sort.Slice(draft.Artifacts, func(left, right int) bool {
		return draft.Artifacts[left].Path < draft.Artifacts[right].Path
	})
	if !reflect.DeepEqual(draft.TestCommands, prepared.template.tests) {
		return ProposalDraft{}, fmt.Errorf("proposal testCommands do not match trusted contract")
	}
	if !reflect.DeepEqual(draft.Acceptance, prepared.template.acceptance) {
		return ProposalDraft{}, fmt.Errorf("proposal acceptanceCriteria do not match trusted contract")
	}
	draft.TestCommands = append([]string(nil), prepared.template.tests...)
	draft.Acceptance = append([]string(nil), prepared.template.acceptance...)
	return draft, nil
}

func prepareProposal(request ProposalRequest) (preparedProposal, error) {
	template, err := validateProposalRequest(request)
	if err != nil {
		return preparedProposal{}, err
	}
	cloned := ProposalRequest{
		SchemaVersion: request.SchemaVersion, RequestID: request.RequestID, Task: request.Task,
		SubjectID: request.SubjectID, TargetURL: request.TargetURL,
		Evidence:             append([]EvidenceItem(nil), request.Evidence...),
		FixturePaths:         append([]string(nil), request.FixturePaths...),
		AllowedArtifactRoots: append([]string(nil), request.AllowedArtifactRoots...),
	}
	prepared := preparedProposal{request: cloned, template: template}
	prepared.prompt = taskPrompt(cloned, template)
	seenEvidence := make(map[string]struct{}, len(cloned.Evidence))
	for _, evidence := range cloned.Evidence {
		if _, exists := seenEvidence[evidence.ID]; exists {
			return preparedProposal{}, fmt.Errorf("duplicate evidence ID %q", evidence.ID)
		}
		seenEvidence[evidence.ID] = struct{}{}
		source, err := sanitizeSource(evidence.Source)
		if err != nil {
			return preparedProposal{}, fmt.Errorf("evidence %q source: %w", evidence.ID, err)
		}
		digest := sha256.Sum256([]byte(evidence.Content))
		hash := hex.EncodeToString(digest[:])
		index := EvidenceIndexEntry{
			ID: evidence.ID, Source: source, MediaType: evidence.MediaType, SHA256: hash,
			Path: "evidence/" + evidence.ID + ".json", Trust: "untrusted-data",
		}
		prepared.evidence = append(prepared.evidence, preparedEvidence{
			index: index,
			envelope: evidenceEnvelope{
				SchemaVersion: "v1", Trust: "untrusted-data", ID: evidence.ID,
				Source: source, MediaType: evidence.MediaType, SHA256: hash, Content: evidence.Content,
			},
		})
	}
	return prepared, nil
}

func validateProposalDraftSchema(document any) error {
	schemaDocument := ProposalDraftSchema()
	location, _ := schemaDocument["$id"].(string)
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	if err := compiler.AddResource(location, schemaDocument); err != nil {
		return fmt.Errorf("load proposal draft schema: %w", err)
	}
	schema, err := compiler.Compile(location)
	if err != nil {
		return fmt.Errorf("compile proposal draft schema: %w", err)
	}
	if err := schema.Validate(document); err != nil {
		return fmt.Errorf("validate proposal draft schema: %w", err)
	}
	return nil
}

func validateCanonicalBundlePath(value string) error {
	if err := validateBundlePath(value); err != nil {
		return err
	}
	if strings.TrimSpace(value) != value || cleanSlashPath(value) != value {
		return fmt.Errorf("path must use canonical relative slash form")
	}
	return nil
}

func pathUnderAllowedRoot(artifactPath string, roots []string) bool {
	for _, root := range roots {
		if strings.HasPrefix(artifactPath, root+"/") {
			return true
		}
	}
	return false
}
