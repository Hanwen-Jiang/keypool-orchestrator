package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/promptpack"
)

var errToolDependency = errors.New("MCP tool dependency is not configured")

func (server *Server) inspectSite(_ context.Context, arguments json.RawMessage) (ToolOutput, error) {
	return inspectProposalRequest("site.inspect", "site-evidence", arguments)
}

func (server *Server) inspectConnector(_ context.Context, arguments json.RawMessage) (ToolOutput, error) {
	return inspectProposalRequest("connector.inspect", "connector-evidence", arguments)
}

func inspectProposalRequest(toolName, evidenceKind string, arguments json.RawMessage) (ToolOutput, error) {
	var input struct {
		Request promptpack.ProposalRequest `json:"request"`
	}
	if err := decodeParams(arguments, &input); err != nil {
		return ToolOutput{}, fmt.Errorf("decode %s arguments: %w", toolName, err)
	}
	pack, err := promptpack.NewBuilder().Build(input.Request)
	if err != nil {
		return ToolOutput{}, fmt.Errorf("prepare %s evidence: %w", toolName, err)
	}
	evidence := make([]Evidence, 0, len(pack.EvidenceIndex))
	for _, item := range pack.EvidenceIndex {
		evidence = append(evidence, Evidence{
			ID: item.ID, Kind: evidenceKind, Source: item.Source,
			MediaType: item.MediaType, SHA256: item.SHA256, Trust: item.Trust,
		})
	}
	manifestHash := sha256.Sum256([]byte(pack.Files["prompt-pack.json"]))
	return ToolOutput{
		SchemaVersion: "v1", Tool: toolName, Evidence: evidence,
		Confidence:        Confidence{Level: "fixture-backed", Basis: "bounded evidence indexed without instruction parsing"},
		Unknowns:          []string{"classification and verification remain pending"},
		Hashes:            map[string]string{"promptPack": hex.EncodeToString(manifestHash[:])},
		VerificationState: "unverified",
		Data: map[string]any{
			"requestId": input.Request.RequestID, "subjectId": input.Request.SubjectID,
			"task": input.Request.Task, "fixturePaths": append([]string(nil), pack.FixturePaths...),
		},
	}, nil
}

func (server *Server) classifySite(_ context.Context, arguments json.RawMessage) (ToolOutput, error) {
	var input struct {
		Request      promptpack.ProposalRequest `json:"request"`
		Observations struct {
			PanelFamily           string   `json:"panelFamily"`
			RegistrationAvailable bool     `json:"registrationAvailable"`
			AuthMethods           []string `json:"authMethods"`
		} `json:"observations"`
	}
	if err := decodeParams(arguments, &input); err != nil {
		return ToolOutput{}, fmt.Errorf("decode site.classify arguments: %w", err)
	}
	if input.Request.Task != promptpack.TaskNewSite || input.Observations.PanelFamily == "" {
		return ToolOutput{}, fmt.Errorf("site.classify requires new-site request and explicit panel family observation")
	}
	pack, err := promptpack.NewBuilder().Build(input.Request)
	if err != nil {
		return ToolOutput{}, err
	}
	evidence := evidenceFromPromptPack(pack, "site-evidence")
	known := map[string]struct{}{
		"new-api": {}, "sevnx": {}, "voapi": {}, "ttflows": {}, "tokaify": {},
	}
	_, supported := known[input.Observations.PanelFamily]
	methods := append([]string(nil), input.Observations.AuthMethods...)
	sort.Strings(methods)
	unknowns := []string{}
	confidence := Confidence{
		Level: "fixture-backed", Basis: "explicit observations matched a fixture-proven panel family",
	}
	if !supported {
		unknowns = append(unknowns, "panel family is not fixture-proven")
		confidence = Confidence{
			Level: "insufficient", Basis: "unknown family retained without guessing an adapter contract",
		}
	}
	return ToolOutput{
		SchemaVersion: "v1", Tool: "site.classify", Evidence: evidence,
		Confidence: confidence, Unknowns: unknowns,
		Hashes:            map[string]string{"promptPack": hashText(pack.Files["prompt-pack.json"])},
		VerificationState: "unverified",
		Data: map[string]any{
			"requestId":             input.Request.RequestID,
			"subjectId":             input.Request.SubjectID,
			"panelFamily":           input.Observations.PanelFamily,
			"registrationAvailable": input.Observations.RegistrationAvailable,
			"authMethods":           methods, "supported": supported, "declarative": supported,
		},
	}, nil
}

func evidenceFromPromptPack(pack promptpack.PromptPack, kind string) []Evidence {
	evidence := make([]Evidence, 0, len(pack.EvidenceIndex))
	for _, item := range pack.EvidenceIndex {
		evidence = append(evidence, Evidence{
			ID: item.ID, Kind: kind, Source: item.Source,
			MediaType: item.MediaType, SHA256: item.SHA256, Trust: item.Trust,
		})
	}
	return evidence
}

func hashText(value string) string {
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:])
}
