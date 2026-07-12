package managedai

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/llm"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/mcp"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/promptpack"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/registry"
)

var offlineVerificationChecks = []registry.CheckKind{
	registry.CheckSchema,
	registry.CheckFixtures,
	registry.CheckContracts,
	registry.CheckSecretScan,
}

type ClientProvider interface {
	Resolve(context.Context, string) (llm.Client, error)
}

type ServiceOptions struct {
	Clients  ClientProvider
	Registry *registry.Service
	Verifier mcp.VerificationExecutor
}

type Service struct {
	clients  ClientProvider
	registry *registry.Service
	verifier mcp.VerificationExecutor
}

type RunInput struct {
	ProfileRevisionID string
	Specification     ProposalSpecification
	MaxOutputTokens   int
	Install           bool
	ConfirmInstall    bool
	ApprovalID        string
}

type RunResult struct {
	Proposal     registry.Proposal
	Diff         registry.ProposalDiff
	Installation *registry.Installation
}

func NewService(options ServiceOptions) (*Service, error) {
	if options.Clients == nil || options.Registry == nil || options.Verifier == nil {
		return nil, fmt.Errorf("managed AI client provider, registry, and verifier are required")
	}
	return &Service{
		clients: options.Clients, registry: options.Registry, verifier: options.Verifier,
	}, nil
}

func (service *Service) Run(ctx context.Context, input RunInput) (RunResult, error) {
	if service == nil || service.clients == nil || service.registry == nil || service.verifier == nil {
		return RunResult{}, fmt.Errorf("managed AI service is not configured")
	}
	if err := validateInstallationIntent(input); err != nil {
		return RunResult{}, err
	}
	if input.ProfileRevisionID == "" || strings.TrimSpace(input.ProfileRevisionID) != input.ProfileRevisionID {
		return RunResult{}, fmt.Errorf("managed AI profile revision ID is required")
	}
	if err := validateProposalSpecification(input.Specification); err != nil {
		return RunResult{}, err
	}
	completionRequest, err := promptpack.BuildManagedRequest(
		input.Specification.Request, input.MaxOutputTokens,
	)
	if err != nil {
		return RunResult{}, err
	}
	client, err := service.clients.Resolve(ctx, input.ProfileRevisionID)
	if err != nil {
		return RunResult{}, fmt.Errorf("resolve managed AI client: %w", err)
	}
	if client == nil {
		return RunResult{}, fmt.Errorf("managed AI client provider returned no client")
	}
	completion, err := client.Complete(ctx, completionRequest)
	if err != nil {
		return RunResult{}, fmt.Errorf("complete managed proposal: %w", err)
	}
	draft, err := promptpack.ParseProposalDraft(
		input.Specification.Request, []byte(completion.Text),
	)
	if err != nil {
		return RunResult{}, fmt.Errorf("parse managed proposal completion: %w", err)
	}
	proposal, err := service.registry.Create(ctx, registry.CreateProposalInput{
		ID: input.Specification.ProposalID, SubjectKind: input.Specification.SubjectKind,
		Version: input.Specification.Version, Request: input.Specification.Request, Draft: draft,
	})
	if err != nil {
		return RunResult{}, fmt.Errorf("create managed registry proposal: %w", err)
	}
	result := RunResult{Proposal: proposal}
	for _, kind := range offlineVerificationChecks {
		updated, _, verificationErr := mcp.RunProposalVerification(
			ctx, service.registry, service.verifier, proposal.ID, kind, nil,
		)
		if updated.ID != "" {
			result.Proposal = updated
		}
		if verificationErr != nil {
			return result, fmt.Errorf("run managed proposal verification %s: %w", kind, verificationErr)
		}
	}
	result.Diff, err = service.registry.ShowDiff(ctx, proposal.ID)
	if err != nil {
		return result, fmt.Errorf("show managed proposal diff: %w", err)
	}
	if !input.Install {
		return result, nil
	}
	installation, err := service.registry.Install(ctx, registry.InstallInput{
		ProposalID: proposal.ID, ApprovalID: input.ApprovalID,
	})
	if err != nil {
		return result, fmt.Errorf("install managed proposal: %w", err)
	}
	result.Installation = &installation
	result.Proposal, err = service.registry.GetProposal(ctx, proposal.ID)
	if err != nil {
		return result, fmt.Errorf("load installed managed proposal: %w", err)
	}
	return result, nil
}

func validateInstallationIntent(input RunInput) error {
	if !input.Install {
		if input.ConfirmInstall || input.ApprovalID != "" {
			return fmt.Errorf("managed proposal confirmation and approval require --install")
		}
		return nil
	}
	if !input.ConfirmInstall || !managedIDPattern.MatchString(input.ApprovalID) {
		return fmt.Errorf("managed proposal installation requires confirmation and a valid approval ID")
	}
	return nil
}

func validateProposalSpecification(specification ProposalSpecification) error {
	if !managedIDPattern.MatchString(specification.ProposalID) ||
		!specification.SubjectKind.Valid() || !managedVersionPattern.MatchString(specification.Version) {
		return fmt.Errorf("managed proposal specification identity is invalid")
	}
	artifactClass := ""
	switch specification.SubjectKind {
	case registry.SubjectKindSite:
		artifactClass = "sites"
	case registry.SubjectKindConnector:
		artifactClass = "connectors"
	case registry.SubjectKindAdapter:
		artifactClass = "adapters"
	}
	wantRoots := []string{
		"registry/" + artifactClass + "/" + specification.Request.SubjectID + "/" + specification.Version,
	}
	if !reflect.DeepEqual(specification.Request.AllowedArtifactRoots, wantRoots) {
		return fmt.Errorf("managed proposal artifact root is not controller-derived")
	}
	if _, err := promptpack.BuildManagedRequest(specification.Request, 0); err != nil {
		return fmt.Errorf("validate managed proposal specification: %w", err)
	}
	return nil
}
