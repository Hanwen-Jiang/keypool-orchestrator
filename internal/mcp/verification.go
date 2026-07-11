package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/registry"
)

var errVerificationFailed = errors.New("proposal verification check failed")

type VerificationExecution struct {
	Passed   bool
	Evidence []registry.EvidenceRef
}

type VerificationExecutor interface {
	Execute(
		context.Context,
		registry.CheckKind,
		registry.Proposal,
		*registry.LiveAuthorization,
	) (VerificationExecution, error)
}

func (server *Server) validateProposalSchema(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	return server.executeVerification(ctx, registry.CheckSchema, arguments)
}

func (server *Server) replayProposalFixtures(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	return server.executeVerification(ctx, registry.CheckFixtures, arguments)
}

func (server *Server) runProposalContractTests(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	return server.executeVerification(ctx, registry.CheckContracts, arguments)
}

func (server *Server) scanProposalSecrets(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	return server.executeVerification(ctx, registry.CheckSecretScan, arguments)
}

func (server *Server) runProposalLiveProbe(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	return server.executeVerification(ctx, registry.CheckLiveProbe, arguments)
}

func (server *Server) executeVerification(
	ctx context.Context,
	kind registry.CheckKind,
	arguments json.RawMessage,
) (ToolOutput, error) {
	if server.registry == nil || server.verifier == nil {
		return ToolOutput{}, errToolDependency
	}
	var input struct {
		ProposalID string `json:"proposalId"`
		Approved   bool   `json:"approved,omitempty"`
		ApprovalID string `json:"approvalId,omitempty"`
	}
	if err := decodeParams(arguments, &input); err != nil || input.ProposalID == "" {
		return ToolOutput{}, fmt.Errorf("decode %s arguments", kind)
	}
	var authorization *registry.LiveAuthorization
	if kind == registry.CheckLiveProbe {
		if !input.Approved || input.ApprovalID == "" {
			return ToolOutput{}, fmt.Errorf("live probe requires explicit approval")
		}
		authorization = &registry.LiveAuthorization{Approved: true, ApprovalID: input.ApprovalID}
	} else if input.Approved || input.ApprovalID != "" {
		return ToolOutput{}, fmt.Errorf("approval fields are valid only for live probe")
	}
	proposal, err := server.registry.GetProposal(ctx, input.ProposalID)
	if err != nil {
		return ToolOutput{}, err
	}
	execution, err := server.verifier.Execute(ctx, kind, proposal, authorization)
	if err != nil {
		return ToolOutput{}, err
	}
	updated, err := server.registry.RecordCheck(ctx, proposal.ID, registry.CheckInput{
		Kind: kind, Passed: execution.Passed, Evidence: execution.Evidence,
		Authorization: authorization,
	})
	if err != nil {
		return ToolOutput{}, err
	}
	output := verificationOutput(kind, updated, execution.Evidence)
	if !execution.Passed {
		return output, errVerificationFailed
	}
	return output, nil
}

func verificationOutput(
	kind registry.CheckKind,
	proposal registry.Proposal,
	references []registry.EvidenceRef,
) ToolOutput {
	evidence := make([]Evidence, 0, len(references))
	for _, reference := range references {
		evidence = append(evidence, Evidence{
			Kind: reference.Kind, Name: reference.Name, SHA256: reference.SHA256,
		})
	}
	return ToolOutput{
		SchemaVersion: "v1", Tool: string(kind), Evidence: evidence,
		Confidence: Confidence{Level: "verified-output", Basis: "fixed verification executor evidence"},
		Unknowns:   []string{}, Hashes: map[string]string{"proposal": proposal.ContentSHA256},
		VerificationState: string(proposal.State),
		Data:              map[string]any{"proposalId": proposal.ID, "passed": proposal.Verification.Checks[kind].Passed},
	}
}
