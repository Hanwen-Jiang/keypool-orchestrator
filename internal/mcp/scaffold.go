package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/promptpack"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/registry"
)

var methodNamePattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{0,63}$`)

type manifestDraftInput struct {
	ProposalID string                     `json:"proposalId"`
	Version    string                     `json:"version"`
	Request    promptpack.ProposalRequest `json:"request"`
	Manifest   map[string]any             `json:"manifest"`
}

type methodDraft struct {
	Name           string `json:"name"`
	Implementation string `json:"implementation"`
	Test           string `json:"test"`
}

func (server *Server) draftSiteManifest(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	return server.draftManifest(ctx, "site.draft_manifest", registry.SubjectKindSite, "site-manifest", arguments)
}

func (server *Server) draftConnectorMapping(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	return server.draftManifest(
		ctx, "connector.draft_mapping", registry.SubjectKindConnector, "connector-manifest", arguments,
	)
}

func (server *Server) draftManifest(
	ctx context.Context,
	toolName string,
	subjectKind registry.SubjectKind,
	artifactKind string,
	arguments json.RawMessage,
) (ToolOutput, error) {
	if server.registry == nil {
		return ToolOutput{}, errToolDependency
	}
	var input manifestDraftInput
	if err := decodeParams(arguments, &input); err != nil {
		return ToolOutput{}, fmt.Errorf("decode %s arguments: %w", toolName, err)
	}
	if input.ProposalID == "" || input.Version == "" || input.Manifest == nil {
		return ToolOutput{}, fmt.Errorf("%s requires proposal ID, version, request, and manifest", toolName)
	}
	content, err := json.Marshal(input.Manifest)
	if err != nil {
		return ToolOutput{}, fmt.Errorf("encode proposed manifest: %w", err)
	}
	root, err := firstArtifactRoot(input.Request)
	if err != nil {
		return ToolOutput{}, err
	}
	draft, err := buildProposalDraft(input.Request, []promptpack.ProposalArtifact{
		newProposalArtifact(artifactKind, root+"/"+artifactKind+".json", string(content)),
	})
	if err != nil {
		return ToolOutput{}, err
	}
	proposal, err := server.registry.Create(ctx, registry.CreateProposalInput{
		ID: input.ProposalID, SubjectKind: subjectKind, Version: input.Version,
		Request: input.Request, Draft: draft,
	})
	if err != nil {
		return ToolOutput{}, err
	}
	if err := server.writeProposalWorkspace(proposal); err != nil {
		return ToolOutput{}, err
	}
	return proposalOutput(toolName, proposal, "declarative manifest validated; no adapter code generated"), nil
}

func (server *Server) scaffoldMinimalAdapter(
	ctx context.Context,
	arguments json.RawMessage,
) (ToolOutput, error) {
	if server.registry == nil {
		return ToolOutput{}, errToolDependency
	}
	var input struct {
		ProposalID         string                     `json:"proposalId"`
		Version            string                     `json:"version"`
		Request            promptpack.ProposalRequest `json:"request"`
		Language           string                     `json:"language"`
		InterfaceMethods   []string                   `json:"interfaceMethods"`
		ImplementedMethods []string                   `json:"implementedMethods"`
		MethodDrafts       []methodDraft              `json:"methodDrafts"`
	}
	if err := decodeParams(arguments, &input); err != nil {
		return ToolOutput{}, fmt.Errorf("decode adapter.scaffold_minimal arguments: %w", err)
	}
	if input.ProposalID == "" || input.Version == "" {
		return ToolOutput{}, fmt.Errorf("adapter scaffold requires proposal ID and version")
	}
	extension, testPath, err := adapterPathFunctions(input.Language)
	if err != nil {
		return ToolOutput{}, err
	}
	interfaceSet, orderedInterface, err := validateMethodSet(input.InterfaceMethods, false)
	if err != nil {
		return ToolOutput{}, fmt.Errorf("interface methods: %w", err)
	}
	implementedSet, _, err := validateMethodSet(input.ImplementedMethods, true)
	if err != nil {
		return ToolOutput{}, fmt.Errorf("implemented methods: %w", err)
	}
	for name := range implementedSet {
		if _, exists := interfaceSet[name]; !exists {
			return ToolOutput{}, fmt.Errorf("implemented method %q is outside the interface", name)
		}
	}
	drafts := make(map[string]methodDraft, len(input.MethodDrafts))
	for _, draft := range input.MethodDrafts {
		if !methodNamePattern.MatchString(draft.Name) || draft.Implementation == "" || draft.Test == "" {
			return ToolOutput{}, fmt.Errorf("method drafts require safe names, implementation, and tests")
		}
		if _, duplicate := drafts[draft.Name]; duplicate {
			return ToolOutput{}, fmt.Errorf("duplicate method draft %q", draft.Name)
		}
		drafts[draft.Name] = draft
	}
	root, err := firstArtifactRoot(input.Request)
	if err != nil {
		return ToolOutput{}, err
	}
	var artifacts []promptpack.ProposalArtifact
	seenBaseNames := map[string]struct{}{}
	missingCount := 0
	for _, name := range orderedInterface {
		if _, implemented := implementedSet[name]; implemented {
			if _, extra := drafts[name]; extra {
				return ToolOutput{}, fmt.Errorf("method %q is already implemented", name)
			}
			continue
		}
		missingCount++
		draft, exists := drafts[name]
		if !exists {
			return ToolOutput{}, fmt.Errorf("missing method draft for %q", name)
		}
		base := strings.ToLower(name)
		if _, collision := seenBaseNames[base]; collision {
			return ToolOutput{}, fmt.Errorf("method paths collide for %q", name)
		}
		seenBaseNames[base] = struct{}{}
		sourcePath := root + "/adapter/" + base + extension
		artifacts = append(artifacts,
			newProposalArtifact("adapter-source", sourcePath, draft.Implementation),
			newProposalArtifact("adapter-test", root+"/adapter/"+testPath(base), draft.Test),
		)
		delete(drafts, name)
	}
	if missingCount == 0 || len(drafts) != 0 {
		return ToolOutput{}, fmt.Errorf("adapter scaffold accepts exactly the missing interface methods")
	}
	draft, err := buildProposalDraft(input.Request, artifacts)
	if err != nil {
		return ToolOutput{}, err
	}
	proposal, err := server.registry.Create(ctx, registry.CreateProposalInput{
		ID: input.ProposalID, SubjectKind: registry.SubjectKindAdapter, Version: input.Version,
		Request: input.Request, Draft: draft,
	})
	if err != nil {
		return ToolOutput{}, err
	}
	if err := server.writeProposalWorkspace(proposal); err != nil {
		return ToolOutput{}, err
	}
	return proposalOutput("adapter.scaffold_minimal", proposal, "only missing interface methods and tests generated"), nil
}

func validateMethodSet(values []string, allowEmpty bool) (map[string]struct{}, []string, error) {
	if len(values) == 0 && !allowEmpty {
		return nil, nil, fmt.Errorf("at least one method is required")
	}
	result := make(map[string]struct{}, len(values))
	ordered := make([]string, 0, len(values))
	for _, value := range values {
		if !methodNamePattern.MatchString(value) {
			return nil, nil, fmt.Errorf("invalid method name %q", value)
		}
		if _, duplicate := result[value]; duplicate {
			return nil, nil, fmt.Errorf("duplicate method %q", value)
		}
		result[value] = struct{}{}
		ordered = append(ordered, value)
	}
	return result, ordered, nil
}

func adapterPathFunctions(language string) (string, func(string) string, error) {
	switch language {
	case "go":
		return ".go", func(base string) string { return base + "_test.go" }, nil
	case "javascript":
		return ".js", func(base string) string { return base + ".test.js" }, nil
	case "python":
		return ".py", func(base string) string { return "test_" + base + ".py" }, nil
	default:
		return "", nil, fmt.Errorf("adapter language must be go, javascript, or python")
	}
}

func buildProposalDraft(
	request promptpack.ProposalRequest,
	artifacts []promptpack.ProposalArtifact,
) (promptpack.ProposalDraft, error) {
	pack, err := promptpack.NewBuilder().Build(request)
	if err != nil {
		return promptpack.ProposalDraft{}, err
	}
	draft := promptpack.ProposalDraft{
		SchemaVersion: "v1", RequestID: request.RequestID, Task: request.Task,
		SubjectID: request.SubjectID, Evidence: append([]promptpack.EvidenceIndexEntry(nil), pack.EvidenceIndex...),
		Artifacts: artifacts, Unknowns: []string{},
		TestCommands: append([]string(nil), pack.TestCommands...),
		Acceptance:   append([]string(nil), pack.AcceptanceCriteria...),
	}
	encoded, err := json.Marshal(draft)
	if err != nil {
		return promptpack.ProposalDraft{}, fmt.Errorf("encode scaffolded proposal draft: %w", err)
	}
	return promptpack.ParseProposalDraft(request, encoded)
}

func newProposalArtifact(kind, path, content string) promptpack.ProposalArtifact {
	digest := sha256.Sum256([]byte(content))
	return promptpack.ProposalArtifact{
		Kind: kind, Path: path, Content: content, SHA256: hex.EncodeToString(digest[:]),
	}
}

func firstArtifactRoot(request promptpack.ProposalRequest) (string, error) {
	if len(request.AllowedArtifactRoots) != 1 {
		return "", fmt.Errorf("scaffold requires exactly one controller-selected artifact root")
	}
	return request.AllowedArtifactRoots[0], nil
}

func proposalOutput(toolName string, proposal registry.Proposal, basis string) ToolOutput {
	evidence := make([]Evidence, 0, len(proposal.Document.Draft.Evidence))
	for _, item := range proposal.Document.Draft.Evidence {
		evidence = append(evidence, Evidence{
			ID: item.ID, Kind: "proposal-evidence", Source: item.Source,
			MediaType: item.MediaType, SHA256: item.SHA256, Trust: item.Trust,
		})
	}
	sort.Slice(evidence, func(left, right int) bool { return evidence[left].ID < evidence[right].ID })
	return ToolOutput{
		SchemaVersion: "v1", Tool: toolName, Evidence: evidence,
		Confidence: Confidence{Level: "schema-constrained", Basis: basis}, Unknowns: []string{},
		Hashes:            map[string]string{"proposal": proposal.ContentSHA256},
		VerificationState: string(proposal.State),
		Data: map[string]any{
			"proposalId": proposal.ID, "subjectKind": proposal.SubjectKind,
			"subjectId": proposal.SubjectID, "version": proposal.Version,
		},
	}
}

func (server *Server) writeProposalWorkspace(proposal registry.Proposal) error {
	if server.proposalWorkRoot == "" {
		return fmt.Errorf("proposal work root is not configured")
	}
	files := make(map[string]string, len(proposal.Document.Draft.Artifacts)+1)
	encoded, err := json.MarshalIndent(proposal.Document, "", "  ")
	if err != nil {
		return fmt.Errorf("encode proposal workspace metadata: %w", err)
	}
	files["proposal.json"] = string(encoded) + "\n"
	for _, artifact := range proposal.Document.Draft.Artifacts {
		files[artifact.Path] = artifact.Content
	}
	return promptpack.WriteBundle(
		filepath.Join(server.proposalWorkRoot, proposal.ID),
		promptpack.PromptPack{Files: files},
	)
}
