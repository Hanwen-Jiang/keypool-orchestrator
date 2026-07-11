package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/registry"
)

func (server *Server) showProposalDiff(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	if server.registry == nil {
		return ToolOutput{}, errToolDependency
	}
	proposalID, err := decodeProposalID(arguments)
	if err != nil {
		return ToolOutput{}, err
	}
	proposal, err := server.registry.GetProposal(ctx, proposalID)
	if err != nil {
		return ToolOutput{}, err
	}
	diff, err := server.registry.ShowDiff(ctx, proposalID)
	if err != nil {
		return ToolOutput{}, err
	}
	evidence := make([]Evidence, 0, len(proposal.Document.Draft.Artifacts))
	for _, artifact := range proposal.Document.Draft.Artifacts {
		evidence = append(evidence, Evidence{
			Kind: artifact.Kind, Name: artifact.Path, SHA256: artifact.SHA256,
		})
	}
	hashes := map[string]string{"proposed": diff.ProposedSHA256}
	if diff.CurrentSHA256 != "" {
		hashes["current"] = diff.CurrentSHA256
	}
	return ToolOutput{
		SchemaVersion: "v1", Tool: "proposal.show_diff", Evidence: evidence,
		Confidence: Confidence{Level: "content-addressed", Basis: "registry proposal and current pointer hashes"},
		Unknowns:   []string{}, Hashes: hashes, VerificationState: string(proposal.State), Data: diff,
	}, nil
}

func (server *Server) installProposal(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	if server.registry == nil {
		return ToolOutput{}, errToolDependency
	}
	var input struct {
		ProposalID string `json:"proposalId"`
		Confirmed  bool   `json:"confirmed"`
		ApprovalID string `json:"approvalId"`
	}
	if err := decodeParams(arguments, &input); err != nil || input.ProposalID == "" ||
		!input.Confirmed || input.ApprovalID == "" {
		return ToolOutput{}, fmt.Errorf("proposal.install requires explicit confirmation and approval ID")
	}
	installation, err := server.registry.Install(ctx, registry.InstallInput{
		ProposalID: input.ProposalID, ApprovalID: input.ApprovalID,
	})
	if err != nil {
		return ToolOutput{}, err
	}
	proposal, err := server.registry.GetProposal(ctx, input.ProposalID)
	if err != nil {
		return ToolOutput{}, err
	}
	return installationOutput("proposal.install", proposal, installation), nil
}

func (server *Server) rollbackProposal(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	if server.registry == nil {
		return ToolOutput{}, errToolDependency
	}
	var input struct {
		SubjectKind registry.SubjectKind `json:"subjectKind"`
		SubjectID   string               `json:"subjectId"`
		Confirmed   bool                 `json:"confirmed"`
		ApprovalID  string               `json:"approvalId"`
	}
	if err := decodeParams(arguments, &input); err != nil || !input.SubjectKind.Valid() ||
		input.SubjectID == "" || !input.Confirmed || input.ApprovalID == "" {
		return ToolOutput{}, fmt.Errorf("invalid proposal.rollback arguments")
	}
	installation, err := server.registry.Rollback(ctx, registry.RollbackInput{
		SubjectKind: input.SubjectKind, SubjectID: input.SubjectID, ApprovalID: input.ApprovalID,
	})
	if err != nil {
		return ToolOutput{}, err
	}
	proposal, err := server.registry.GetProposal(ctx, installation.ProposalID)
	if err != nil {
		return ToolOutput{}, err
	}
	return installationOutput("proposal.rollback", proposal, installation), nil
}

func decodeProposalID(arguments json.RawMessage) (string, error) {
	var input struct {
		ProposalID string `json:"proposalId"`
	}
	if err := decodeParams(arguments, &input); err != nil || input.ProposalID == "" {
		return "", fmt.Errorf("proposal ID is required")
	}
	return input.ProposalID, nil
}

func installationOutput(
	toolName string,
	proposal registry.Proposal,
	installation registry.Installation,
) ToolOutput {
	encoded, _ := json.Marshal(installation)
	digest := sha256.Sum256(encoded)
	return ToolOutput{
		SchemaVersion: "v1", Tool: toolName,
		Evidence: []Evidence{{
			Kind: "registry-installation", Name: installation.ID,
			SHA256: hex.EncodeToString(digest[:]),
		}},
		Confidence: Confidence{Level: "transactional", Basis: "SQLite current pointer and manifest update committed together"},
		Unknowns:   []string{},
		Hashes: map[string]string{
			"proposal": proposal.ContentSHA256, "installation": hex.EncodeToString(digest[:]),
		},
		VerificationState: string(proposal.State), Data: installation,
	}
}
