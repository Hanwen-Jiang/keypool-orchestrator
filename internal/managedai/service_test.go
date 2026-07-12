package managedai

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/llm"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/mcp"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/promptpack"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/registry"
)

func TestServiceCreatesVerifiesAndShowsDiffThroughImmutableBoundary(t *testing.T) {
	specification, draft := managedSiteProposalFixture(t)
	client := &recordingManagedClient{completion: encodeManagedDraft(t, draft)}
	provider := &recordingClientProvider{client: client}
	verifier := &recordingManagedVerifier{}
	service, registryService, _ := openManagedService(t, provider, verifier)

	result, err := service.Run(context.Background(), RunInput{
		ProfileRevisionID: "profile-revision-selected",
		Specification:     specification,
		MaxOutputTokens:   2048,
	})
	if err != nil {
		t.Fatalf("run managed proposal: %v", err)
	}
	wantChecks := []registry.CheckKind{
		registry.CheckSchema,
		registry.CheckFixtures,
		registry.CheckContracts,
		registry.CheckSecretScan,
	}
	if !reflect.DeepEqual(provider.revisionIDs, []string{"profile-revision-selected"}) ||
		len(client.requests) != 1 || !reflect.DeepEqual(client.requests[0].ResponseSchema, promptpack.ProposalDraftSchema()) ||
		client.requests[0].MaxOutputTokens != 2048 || !reflect.DeepEqual(verifier.calls, wantChecks) {
		t.Fatalf(
			"managed composition revisions=%#v requests=%#v checks=%#v",
			provider.revisionIDs, client.requests, verifier.calls,
		)
	}
	if result.Proposal.State != registry.StateVerified || result.Installation != nil ||
		result.Diff.SubjectID != specification.Request.SubjectID ||
		result.Diff.ProposedSHA256 != result.Proposal.ContentSHA256 || !result.Diff.Changed {
		t.Fatalf("managed result=%#v", result)
	}
	persisted, err := registryService.GetProposal(context.Background(), specification.ProposalID)
	if err != nil || !reflect.DeepEqual(persisted, result.Proposal) {
		t.Fatalf("persisted managed proposal=%#v error=%v", persisted, err)
	}
}

func TestServiceInstallsOnlyWithConfirmedApproval(t *testing.T) {
	specification, draft := managedSiteProposalFixture(t)
	client := &recordingManagedClient{completion: encodeManagedDraft(t, draft)}
	provider := &recordingClientProvider{client: client}
	verifier := &recordingManagedVerifier{}
	service, _, databaseHandle := openManagedService(t, provider, verifier)

	result, err := service.Run(context.Background(), RunInput{
		ProfileRevisionID: "profile-revision-install",
		Specification:     specification,
		Install:           true,
		ConfirmInstall:    true,
		ApprovalID:        "approval-managed-install",
	})
	if err != nil {
		t.Fatalf("run confirmed managed installation: %v", err)
	}
	if result.Installation == nil || result.Installation.ApprovalID != "approval-managed-install" ||
		result.Proposal.State != registry.StateInstalled {
		t.Fatalf("confirmed managed installation=%#v", result)
	}
	if countRegistryRows(t, databaseHandle, "registry_installations") != 1 {
		t.Fatal("confirmed managed proposal did not create exactly one installation")
	}
}

func TestServiceRejectsIncompleteInstallationIntentBeforeCompletion(t *testing.T) {
	tests := []struct {
		name     string
		install  bool
		confirm  bool
		approval string
	}{
		{name: "install without confirmation", install: true, approval: "approval-managed"},
		{name: "install without approval", install: true, confirm: true},
		{name: "confirmation without install", confirm: true, approval: "approval-managed"},
		{name: "approval without install", approval: "approval-managed"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			specification, draft := managedSiteProposalFixture(t)
			client := &recordingManagedClient{completion: encodeManagedDraft(t, draft)}
			provider := &recordingClientProvider{client: client}
			verifier := &recordingManagedVerifier{}
			service, _, databaseHandle := openManagedService(t, provider, verifier)
			_, err := service.Run(context.Background(), RunInput{
				ProfileRevisionID: "profile-revision-invalid-install",
				Specification:     specification, Install: test.install,
				ConfirmInstall: test.confirm, ApprovalID: test.approval,
			})
			if err == nil || len(provider.revisionIDs) != 0 || len(client.requests) != 0 ||
				len(verifier.calls) != 0 || countRegistryRows(t, databaseHandle, "registry_proposals") != 0 ||
				countRegistryRows(t, databaseHandle, "registry_installations") != 0 {
				t.Fatalf(
					"incomplete install error=%v revisions=%#v requests=%d checks=%#v",
					err, provider.revisionIDs, len(client.requests), verifier.calls,
				)
			}
		})
	}
}

func TestServiceRejectsUnboundCompletionBeforeRegistryOrVerification(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*promptpack.ProposalDraft) []byte
	}{
		{
			name: "request ID",
			mutate: func(draft *promptpack.ProposalDraft) []byte {
				draft.RequestID = "request-injected"
				return encodeManagedDraft(t, *draft)
			},
		},
		{
			name: "evidence hash",
			mutate: func(draft *promptpack.ProposalDraft) []byte {
				draft.Evidence[0].SHA256 = strings.Repeat("a", 64)
				return encodeManagedDraft(t, *draft)
			},
		},
		{
			name: "artifact root",
			mutate: func(draft *promptpack.ProposalDraft) []byte {
				draft.Artifacts[0].Path = "registry/sites/other/1.0.0/site-manifest.json"
				return encodeManagedDraft(t, *draft)
			},
		},
		{
			name: "trailing JSON",
			mutate: func(draft *promptpack.ProposalDraft) []byte {
				return append(encodeManagedDraft(t, *draft), []byte(` {}`)...)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			specification, draft := managedSiteProposalFixture(t)
			client := &recordingManagedClient{completion: test.mutate(&draft)}
			provider := &recordingClientProvider{client: client}
			verifier := &recordingManagedVerifier{}
			service, _, databaseHandle := openManagedService(t, provider, verifier)
			if _, err := service.Run(context.Background(), RunInput{
				ProfileRevisionID: "profile-revision-unbound",
				Specification:     specification,
			}); err == nil || len(client.requests) != 1 || len(verifier.calls) != 0 ||
				countRegistryRows(t, databaseHandle, "registry_proposals") != 0 {
				t.Fatalf("unbound completion error=%v requests=%d checks=%#v", err, len(client.requests), verifier.calls)
			}
		})
	}
}

func TestServiceStopsAfterPersistedFailedVerification(t *testing.T) {
	specification, draft := managedSiteProposalFixture(t)
	client := &recordingManagedClient{completion: encodeManagedDraft(t, draft)}
	provider := &recordingClientProvider{client: client}
	verifier := &recordingManagedVerifier{fail: registry.CheckFixtures}
	service, registryService, databaseHandle := openManagedService(t, provider, verifier)

	_, err := service.Run(context.Background(), RunInput{
		ProfileRevisionID: "profile-revision-failed-check",
		Specification:     specification, Install: true, ConfirmInstall: true,
		ApprovalID: "approval-must-not-install",
	})
	if err == nil || !reflect.DeepEqual(verifier.calls, []registry.CheckKind{
		registry.CheckSchema, registry.CheckFixtures,
	}) || countRegistryRows(t, databaseHandle, "registry_installations") != 0 {
		t.Fatalf("failed managed verification error=%v checks=%#v", err, verifier.calls)
	}
	persisted, loadErr := registryService.GetProposal(context.Background(), specification.ProposalID)
	if loadErr != nil || persisted.State != registry.StateDraft ||
		persisted.Verification.Checks[registry.CheckFixtures].Passed {
		t.Fatalf("failed managed proposal=%#v error=%v", persisted, loadErr)
	}
}

type recordingManagedClient struct {
	completion []byte
	requests   []llm.CompletionRequest
}

func (client *recordingManagedClient) Complete(
	_ context.Context,
	request llm.CompletionRequest,
) (llm.Completion, error) {
	client.requests = append(client.requests, request)
	return llm.Completion{Text: string(client.completion), Model: "fixture-managed-model"}, nil
}

type recordingClientProvider struct {
	client      llm.Client
	revisionIDs []string
	err         error
}

func (provider *recordingClientProvider) Resolve(
	_ context.Context,
	revisionID string,
) (llm.Client, error) {
	provider.revisionIDs = append(provider.revisionIDs, revisionID)
	if provider.err != nil {
		return nil, provider.err
	}
	return provider.client, nil
}

type recordingManagedVerifier struct {
	calls []registry.CheckKind
	fail  registry.CheckKind
}

func (verifier *recordingManagedVerifier) Execute(
	_ context.Context,
	kind registry.CheckKind,
	proposal registry.Proposal,
	authorization *registry.LiveAuthorization,
) (mcp.VerificationExecution, error) {
	if authorization != nil {
		return mcp.VerificationExecution{}, errors.New("managed offline verification received live authorization")
	}
	verifier.calls = append(verifier.calls, kind)
	digest := sha256.Sum256([]byte(string(kind) + "\x00" + proposal.ContentSHA256))
	return mcp.VerificationExecution{
		Passed: kind != verifier.fail,
		Evidence: []registry.EvidenceRef{{
			Kind: string(kind), Name: "managed-fixture",
			SHA256: hex.EncodeToString(digest[:]),
		}},
	}, nil
}

func openManagedService(
	t *testing.T,
	provider ClientProvider,
	verifier mcp.VerificationExecutor,
) (*Service, *registry.Service, *sql.DB) {
	t.Helper()
	databasePath := filepath.Join(t.TempDir(), "managed.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open managed service database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	base := time.Date(2026, 7, 12, 1, 0, 0, 0, time.UTC)
	tick := 0
	registryService := registry.NewService(databaseHandle, registry.ServiceOptions{
		Now: func() time.Time {
			tick++
			return base.Add(time.Duration(tick) * time.Second)
		},
		NewID: func() string { return "installation-managed-fixture" },
	})
	service, err := NewService(ServiceOptions{
		Clients: provider, Registry: registryService, Verifier: verifier,
	})
	if err != nil {
		t.Fatalf("create managed service: %v", err)
	}
	return service, registryService, databaseHandle
}

func managedSiteProposalFixture(t *testing.T) (ProposalSpecification, promptpack.ProposalDraft) {
	t.Helper()
	specification, err := ParseRequestDocument(encodeManagedRequestDocument(
		t, registry.SubjectKindSite, promptpack.TaskNewSite,
	))
	if err != nil {
		t.Fatalf("parse managed service request fixture: %v", err)
	}
	pack, err := promptpack.NewBuilder().Build(specification.Request)
	if err != nil {
		t.Fatalf("build managed service prompt pack: %v", err)
	}
	manifestContent, err := os.ReadFile(filepath.Join(
		"..", "..", "contracts", "examples", "v1", "valid", "site-manifest.json",
	))
	if err != nil {
		t.Fatalf("read managed site manifest fixture: %v", err)
	}
	var manifest map[string]any
	if err := json.Unmarshal(manifestContent, &manifest); err != nil {
		t.Fatalf("decode managed site manifest fixture: %v", err)
	}
	manifest["siteId"] = specification.Request.SubjectID
	manifestContent, err = json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode managed site manifest fixture: %v", err)
	}
	artifactContent := string(manifestContent)
	artifactHash := sha256.Sum256([]byte(artifactContent))
	root := specification.Request.AllowedArtifactRoots[0]
	return specification, promptpack.ProposalDraft{
		SchemaVersion: "v1", RequestID: specification.Request.RequestID,
		Task: specification.Request.Task, SubjectID: specification.Request.SubjectID,
		Evidence: pack.EvidenceIndex,
		Artifacts: []promptpack.ProposalArtifact{{
			Kind: "site-manifest", Path: root + "/site-manifest.json",
			Content: artifactContent, SHA256: hex.EncodeToString(artifactHash[:]),
		}},
		Unknowns: []string{}, TestCommands: pack.TestCommands, Acceptance: pack.AcceptanceCriteria,
	}
}

func encodeManagedDraft(t *testing.T, draft promptpack.ProposalDraft) []byte {
	t.Helper()
	encoded, err := json.Marshal(draft)
	if err != nil {
		t.Fatalf("encode managed proposal draft: %v", err)
	}
	return encoded
}

func countRegistryRows(t *testing.T, databaseHandle *sql.DB, table string) int {
	t.Helper()
	if table != "registry_proposals" && table != "registry_installations" {
		t.Fatalf("unsupported registry table %q", table)
	}
	var count int
	if err := databaseHandle.QueryRowContext(
		context.Background(), "SELECT COUNT(*) FROM "+table,
	).Scan(&count); err != nil {
		t.Fatalf("count %s rows: %v", table, err)
	}
	return count
}
