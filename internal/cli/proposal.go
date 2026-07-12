package cli

import (
	"fmt"
	"io"
	"os"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/managedai"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/mcp"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/registry"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/spf13/cobra"
)

const maxManagedProposalRequestBytes = 4 * 1024 * 1024

type managedProposalResult struct {
	SchemaVersion string                 `json:"schemaVersion"`
	Proposal      managedProposalSummary `json:"proposal"`
	Diff          registry.ProposalDiff  `json:"diff"`
	Installation  *registry.Installation `json:"installation,omitempty"`
}

type managedProposalSummary struct {
	ID            string                 `json:"id"`
	SubjectKind   registry.SubjectKind   `json:"subjectKind"`
	SubjectID     string                 `json:"subjectId"`
	Version       string                 `json:"version"`
	State         registry.ProposalState `json:"state"`
	ContentSHA256 string                 `json:"contentSha256"`
	CreatedAt     string                 `json:"createdAt"`
	VerifiedAt    string                 `json:"verifiedAt,omitempty"`
}

func (app *application) newProposalCommand() *cobra.Command {
	command := &cobra.Command{Use: "proposal", Short: "Manage registry proposals"}
	command.AddCommand(app.newManagedProposalCommand())
	return command
}

func (app *application) newManagedProposalCommand() *cobra.Command {
	var profileRevisionID, requestFile, repositoryRoot, approvalID string
	var maxOutputTokens int
	var install, confirmInstall bool
	command := &cobra.Command{
		Use:   "managed",
		Short: "Create and verify a proposal with a configured embedded LLM",
		Args:  cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			if profileRevisionID == "" || requestFile == "" || repositoryRoot == "" {
				return fmt.Errorf("--profile-revision, --request-file, and --repository-root are required")
			}
			encoded, err := readManagedProposalRequest(requestFile)
			if err != nil {
				return err
			}
			specification, err := managedai.ParseRequestDocument(encoded)
			if err != nil {
				return err
			}
			databaseHandle, err := app.openDatabase(command.Context())
			if err != nil {
				return err
			}
			defer databaseHandle.Close()
			secretResolver := app.managedSecretResolver
			if secretResolver == nil {
				secretResolver = secrets.NewResolver(secrets.ResolverOptions{})
			}
			clients, err := managedai.NewProfileClientResolver(
				databaseHandle,
				managedai.ProfileClientResolverOptions{
					SecretResolver: secretResolver, HTTPClient: app.managedHTTPClient,
				},
			)
			if err != nil {
				return err
			}
			verifier, err := mcp.NewLocalVerificationExecutor(mcp.LocalVerificationOptions{
				RepositoryRoot: repositoryRoot, Commands: app.managedVerificationCommands,
			})
			if err != nil {
				return err
			}
			service, err := managedai.NewService(managedai.ServiceOptions{
				Clients:  clients,
				Registry: registry.NewService(databaseHandle, registry.ServiceOptions{Now: app.now}),
				Verifier: verifier,
			})
			if err != nil {
				return err
			}
			result, err := service.Run(command.Context(), managedai.RunInput{
				ProfileRevisionID: profileRevisionID, Specification: specification,
				MaxOutputTokens: maxOutputTokens, Install: install,
				ConfirmInstall: confirmInstall, ApprovalID: approvalID,
			})
			if err != nil {
				return err
			}
			app.progress("managed proposal %s is %s", result.Proposal.ID, result.Proposal.State)
			return app.writeResult(projectManagedProposal(result))
		},
	}
	command.Flags().StringVar(&profileRevisionID, "profile-revision", "", "exact immutable profile revision ID")
	command.Flags().StringVar(&requestFile, "request-file", "", "managed proposal request JSON file")
	command.Flags().StringVar(&repositoryRoot, "repository-root", "", "repository root used for offline verification")
	command.Flags().IntVar(&maxOutputTokens, "max-output-tokens", 4096, "maximum managed LLM output tokens")
	command.Flags().BoolVar(&install, "install", false, "install the proposal after verification")
	command.Flags().BoolVar(&confirmInstall, "confirm-install", false, "explicitly confirm managed proposal installation")
	command.Flags().StringVar(&approvalID, "approval-id", "", "persisted approval identifier for installation")
	return command
}

func readManagedProposalRequest(path string) ([]byte, error) {
	pathInfo, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("inspect managed proposal request: %w", err)
	}
	if pathInfo.Mode()&os.ModeSymlink != 0 || !pathInfo.Mode().IsRegular() ||
		pathInfo.Size() > maxManagedProposalRequestBytes {
		return nil, fmt.Errorf("managed proposal request must be one bounded non-symlink regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open managed proposal request: %w", err)
	}
	defer file.Close()
	openedInfo, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("inspect opened managed proposal request: %w", err)
	}
	if !openedInfo.Mode().IsRegular() || !os.SameFile(pathInfo, openedInfo) ||
		openedInfo.Size() > maxManagedProposalRequestBytes {
		return nil, fmt.Errorf("managed proposal request changed during open")
	}
	encoded, err := io.ReadAll(io.LimitReader(file, maxManagedProposalRequestBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read managed proposal request: %w", err)
	}
	if len(encoded) == 0 || len(encoded) > maxManagedProposalRequestBytes {
		return nil, fmt.Errorf("managed proposal request must be one bounded JSON object")
	}
	return encoded, nil
}

func projectManagedProposal(result managedai.RunResult) managedProposalResult {
	proposal := result.Proposal
	return managedProposalResult{
		SchemaVersion: "v1",
		Proposal: managedProposalSummary{
			ID: proposal.ID, SubjectKind: proposal.SubjectKind, SubjectID: proposal.SubjectID,
			Version: proposal.Version, State: proposal.State, ContentSHA256: proposal.ContentSHA256,
			CreatedAt: proposal.CreatedAt, VerifiedAt: proposal.VerifiedAt,
		},
		Diff: result.Diff, Installation: result.Installation,
	}
}
