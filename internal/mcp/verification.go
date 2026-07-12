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
	updated, execution, err := RunProposalVerification(
		ctx, server.registry, server.verifier, input.ProposalID, kind, authorization,
	)
	if err != nil && !errors.Is(err, errVerificationFailed) {
		return ToolOutput{}, err
	}
	output := verificationOutput(kind, updated, execution.Evidence)
	return output, err
}

func RunProposalVerification(
	ctx context.Context,
	registryService *registry.Service,
	verifier VerificationExecutor,
	proposalID string,
	kind registry.CheckKind,
	authorization *registry.LiveAuthorization,
) (registry.Proposal, VerificationExecution, error) {
	if registryService == nil || verifier == nil {
		return registry.Proposal{}, VerificationExecution{}, errToolDependency
	}
	if !kind.Valid() {
		return registry.Proposal{}, VerificationExecution{}, fmt.Errorf("unsupported verification kind %q", kind)
	}
	if kind == registry.CheckLiveProbe {
		if authorization == nil || !authorization.Approved || authorization.ApprovalID == "" {
			return registry.Proposal{}, VerificationExecution{}, fmt.Errorf("live probe requires explicit approval")
		}
	} else if authorization != nil {
		return registry.Proposal{}, VerificationExecution{}, fmt.Errorf("authorization applies only to live probe")
	}
	proposal, err := registryService.GetProposal(ctx, proposalID)
	if err != nil {
		return registry.Proposal{}, VerificationExecution{}, err
	}
	execution, err := verifier.Execute(ctx, kind, proposal, authorization)
	if err != nil {
		return registry.Proposal{}, VerificationExecution{}, err
	}
	updated, err := registryService.RecordCheck(ctx, proposal.ID, registry.CheckInput{
		Kind: kind, Passed: execution.Passed, Evidence: execution.Evidence,
		Authorization: authorization,
	})
	if err != nil {
		return registry.Proposal{}, VerificationExecution{}, err
	}
	if !execution.Passed {
		return updated, execution, errVerificationFailed
	}
	return updated, execution, nil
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
