package registry

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/promptpack"
)

func TestProposalVerificationInstallAndRollbackLifecycle(t *testing.T) {
	service, databaseHandle := openRegistryTestService(t)
	ctx := context.Background()

	requestV1, draftV1 := siteProposalFixture(t, "1.0.0")
	proposalV1, err := service.Create(ctx, CreateProposalInput{
		ID: "proposal-site-v1", SubjectKind: SubjectKindSite,
		Version: "1.0.0", Request: requestV1, Draft: draftV1,
	})
	if err != nil {
		t.Fatalf("create v1 proposal: %v", err)
	}
	if proposalV1.State != StateDraft || proposalV1.ContentSHA256 == "" ||
		proposalV1.Document.Draft.RequestID != requestV1.RequestID {
		t.Fatalf("created v1 proposal=%#v", proposalV1)
	}
	if _, err := service.Install(ctx, InstallInput{
		ProposalID: proposalV1.ID, ApprovalID: "approval-install-v1",
	}); !errors.Is(err, ErrProposalUnverified) {
		t.Fatalf("unverified install error=%v", err)
	}

	if _, err := service.RecordCheck(ctx, proposalV1.ID, CheckInput{
		Kind: CheckLiveProbe, Passed: true,
		Evidence:      []EvidenceRef{{Kind: "live-probe", Name: "fixture-probe", SHA256: strings.Repeat("e", 64)}},
		Authorization: &LiveAuthorization{Approved: true, ApprovalID: "approval-fixture-v1"},
	}); err != nil {
		t.Fatalf("record explicitly authorized live probe: %v", err)
	}
	verifiedV1 := recordRequiredChecks(t, service, proposalV1.ID, false)
	if verifiedV1.State != StateVerified || verifiedV1.VerifiedAt == "" ||
		len(verifiedV1.Verification.Checks) != 5 ||
		verifiedV1.Verification.ProposalSHA256 != proposalV1.ContentSHA256 {
		t.Fatalf("verified v1 proposal=%#v", verifiedV1)
	}

	installedV1, err := service.Install(ctx, InstallInput{
		ProposalID: proposalV1.ID, ApprovalID: "approval-install-v1",
	})
	if err != nil {
		t.Fatalf("install v1 proposal: %v", err)
	}
	if !installedV1.IsCurrent || installedV1.Version != "1.0.0" {
		t.Fatalf("v1 installation=%#v", installedV1)
	}
	assertInstalledSiteVersion(t, databaseHandle, "1.0.0")

	requestV2, draftV2 := siteProposalFixture(t, "2.0.0")
	proposalV2, err := service.Create(ctx, CreateProposalInput{
		ID: "proposal-site-v2", SubjectKind: SubjectKindSite,
		Version: "2.0.0", Request: requestV2, Draft: draftV2,
	})
	if err != nil {
		t.Fatalf("create v2 proposal: %v", err)
	}
	recordRequiredChecks(t, service, proposalV2.ID, true)
	installedV2, err := service.Install(ctx, InstallInput{
		ProposalID: proposalV2.ID, ApprovalID: "approval-install-v2",
	})
	if err != nil {
		t.Fatalf("install v2 proposal: %v", err)
	}
	if !installedV2.IsCurrent || installedV2.Version != "2.0.0" {
		t.Fatalf("v2 installation=%#v", installedV2)
	}
	assertInstalledSiteVersion(t, databaseHandle, "2.0.0")

	rolledBack, err := service.Rollback(ctx, RollbackInput{
		SubjectKind: SubjectKindSite, SubjectID: "fixture-new-api",
		ApprovalID: "approval-rollback-v1",
	})
	if err != nil {
		t.Fatalf("roll back site: %v", err)
	}
	if !rolledBack.IsCurrent || rolledBack.Version != "1.0.0" || rolledBack.ProposalID != proposalV1.ID ||
		rolledBack.ApprovalID != "approval-rollback-v1" {
		t.Fatalf("rollback installation=%#v", rolledBack)
	}
	assertInstalledSiteVersion(t, databaseHandle, "1.0.0")

	history, err := service.ListInstallations(ctx, SubjectKindSite, "fixture-new-api")
	if err != nil {
		t.Fatalf("list installation history: %v", err)
	}
	if len(history) != 3 || history[0].IsCurrent || history[1].IsCurrent || !history[2].IsCurrent {
		t.Fatalf("installation history=%#v", history)
	}
	var proposalCount int
	if err := databaseHandle.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM registry_proposals
		WHERE subject_kind = 'site' AND subject_id = 'fixture-new-api'`,
	).Scan(&proposalCount); err != nil || proposalCount != 2 {
		t.Fatalf("proposal history count=%d error=%v", proposalCount, err)
	}
}

func TestVerificationRequiresExactEvidenceAndExplicitLiveAuthorization(t *testing.T) {
	service, _ := openRegistryTestService(t)
	ctx := context.Background()
	request, draft := siteProposalFixture(t, "1.0.0")
	proposal, err := service.Create(ctx, CreateProposalInput{
		ID: "proposal-verification-boundary", SubjectKind: SubjectKindSite,
		Version: "1.0.0", Request: request, Draft: draft,
	})
	if err != nil {
		t.Fatalf("create proposal: %v", err)
	}

	invalid := []CheckInput{
		{Kind: CheckSchema, Passed: true},
		{
			Kind: CheckKind("evidence-command"), Passed: true,
			Evidence: []EvidenceRef{{Kind: "command", Name: "injected", SHA256: strings.Repeat("a", 64)}},
		},
		{
			Kind: CheckLiveProbe, Passed: true,
			Evidence: []EvidenceRef{{Kind: "live-probe", Name: "fixture", SHA256: strings.Repeat("b", 64)}},
		},
		{
			Kind: CheckLiveProbe, Passed: true,
			Evidence:      []EvidenceRef{{Kind: "live-probe", Name: "fixture", SHA256: strings.Repeat("b", 64)}},
			Authorization: &LiveAuthorization{Approved: false, ApprovalID: "approval-denied"},
		},
	}
	for index, input := range invalid {
		if _, err := service.RecordCheck(ctx, proposal.ID, input); !errors.Is(err, ErrVerificationEvidence) {
			t.Fatalf("invalid verification[%d] error=%v", index, err)
		}
	}

	failedLive, err := service.RecordCheck(ctx, proposal.ID, CheckInput{
		Kind: CheckLiveProbe, Passed: false,
		Evidence:      []EvidenceRef{{Kind: "live-probe", Name: "fixture", SHA256: strings.Repeat("c", 64)}},
		Authorization: &LiveAuthorization{Approved: true, ApprovalID: "approval-fixture"},
	})
	if err != nil || failedLive.State != StateDraft {
		t.Fatalf("record failed live probe proposal=%#v error=%v", failedLive, err)
	}
	afterRequired := recordRequiredChecks(t, service, proposal.ID, false)
	if afterRequired.State != StateDraft {
		t.Fatalf("failed optional live probe allowed verification: %#v", afterRequired)
	}

	verified, err := service.RecordCheck(ctx, proposal.ID, CheckInput{
		Kind: CheckLiveProbe, Passed: true,
		Evidence:      []EvidenceRef{{Kind: "live-probe", Name: "fixture", SHA256: strings.Repeat("d", 64)}},
		Authorization: &LiveAuthorization{Approved: true, ApprovalID: "approval-fixture"},
	})
	if err != nil || verified.State != StateVerified {
		t.Fatalf("replace live probe proposal=%#v error=%v", verified, err)
	}
	if _, err := service.RecordCheck(ctx, proposal.ID, requiredCheck(CheckSchema, "f")); !errors.Is(err, ErrProposalState) {
		t.Fatalf("verified proposal accepted changed evidence: %v", err)
	}
}

func TestCreateProposalRejectsManifestIdentityAndVersionMismatch(t *testing.T) {
	service, _ := openRegistryTestService(t)
	ctx := context.Background()
	request, draft := siteProposalFixture(t, "1.0.0")

	tests := []struct {
		name    string
		version string
		mutate  func(*promptpack.ProposalDraft)
	}{
		{name: "input version", version: "2.0.0", mutate: func(*promptpack.ProposalDraft) {}},
		{
			name: "manifest subject", version: "1.0.0",
			mutate: func(draft *promptpack.ProposalDraft) {
				draft.SubjectID = "different-site"
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			candidate := cloneDraft(t, draft)
			test.mutate(&candidate)
			_, err := service.Create(ctx, CreateProposalInput{
				ID:          "proposal-mismatch-" + strings.ReplaceAll(test.name, " ", "-"),
				SubjectKind: SubjectKindSite, Version: test.version,
				Request: request, Draft: candidate,
			})
			if err == nil {
				t.Fatal("mismatched proposal was accepted")
			}
		})
	}
}

func TestCreateAdapterProposalRejectsNonCodeOrMixedLanguageArtifacts(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*promptpack.ProposalDraft)
	}{
		{
			name: "non-adapter artifact kind",
			mutate: func(draft *promptpack.ProposalDraft) {
				draft.Artifacts[0].Kind = "site-manifest"
			},
		},
		{
			name: "mixed implementation languages",
			mutate: func(draft *promptpack.ProposalDraft) {
				draft.Artifacts[1].Path = strings.TrimSuffix(draft.Artifacts[1].Path, ".go") + ".py"
			},
		},
		{
			name: "missing adapter test",
			mutate: func(draft *promptpack.ProposalDraft) {
				draft.Artifacts = draft.Artifacts[:1]
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			service, _ := openRegistryTestService(t)
			request, draft := adapterProposalFixture(t, "1.0.0", "package adapter")
			test.mutate(&draft)
			if _, err := service.Create(context.Background(), CreateProposalInput{
				ID: "proposal-invalid-adapter", SubjectKind: SubjectKindAdapter,
				Version: "1.0.0", Request: request, Draft: draft,
			}); err == nil || !strings.Contains(err.Error(), "adapter") {
				t.Fatalf("invalid adapter proposal error=%v", err)
			}
		})
	}
}

func TestConnectorProposalInstallsValidatedManifestAndApproval(t *testing.T) {
	service, databaseHandle := openRegistryTestService(t)
	request, draft := connectorProposalFixture(t, "1.0.0")
	proposal, err := service.Create(context.Background(), CreateProposalInput{
		ID: "proposal-connector-v1", SubjectKind: SubjectKindConnector,
		Version: "1.0.0", Request: request, Draft: draft,
	})
	if err != nil {
		t.Fatalf("create connector proposal: %v", err)
	}
	recordRequiredChecks(t, service, proposal.ID, true)
	installation, err := service.Install(context.Background(), InstallInput{
		ProposalID: proposal.ID, ApprovalID: "approval-connector-v1",
	})
	if err != nil {
		t.Fatalf("install connector proposal: %v", err)
	}
	if installation.ApprovalID != "approval-connector-v1" {
		t.Fatalf("connector installation=%#v", installation)
	}
	var kind, version, manifestJSON string
	if err := databaseHandle.QueryRowContext(context.Background(), `
		SELECT kind, current_version, manifest_json
		FROM connectors WHERE id = 'local-fixture-sink'`,
	).Scan(&kind, &version, &manifestJSON); err != nil {
		t.Fatalf("load installed connector: %v", err)
	}
	if kind != "sink" || version != "1.0.0" || !strings.Contains(manifestJSON, `"connectorId":"local-fixture-sink"`) {
		t.Fatalf("installed connector kind=%q version=%q manifest=%s", kind, version, manifestJSON)
	}
}

func TestAdapterInstallationResolvesContentAddressedProposalAndRollsBack(t *testing.T) {
	service, _ := openRegistryTestService(t)
	ctx := context.Background()

	requestV1, draftV1 := adapterProposalFixture(t, "1.0.0", "return \"v1\"")
	proposalV1, err := service.Create(ctx, CreateProposalInput{
		ID: "proposal-adapter-v1", SubjectKind: SubjectKindAdapter,
		Version: "1.0.0", Request: requestV1, Draft: draftV1,
	})
	if err != nil {
		t.Fatalf("create adapter v1 proposal: %v", err)
	}
	recordRequiredChecks(t, service, proposalV1.ID, true)
	if _, err := service.Install(ctx, InstallInput{
		ProposalID: proposalV1.ID, ApprovalID: "approval-adapter-v1",
	}); err != nil {
		t.Fatalf("install adapter v1 proposal: %v", err)
	}
	currentV1, err := service.CurrentProposal(ctx, SubjectKindAdapter, "custom-mail-adapter")
	if err != nil {
		t.Fatalf("resolve installed adapter v1 proposal: %v", err)
	}
	assertCurrentAdapterArtifact(t, currentV1, proposalV1, "return \"v1\"")

	requestV2, draftV2 := adapterProposalFixture(t, "2.0.0", "return \"v2\"")
	proposalV2, err := service.Create(ctx, CreateProposalInput{
		ID: "proposal-adapter-v2", SubjectKind: SubjectKindAdapter,
		Version: "2.0.0", Request: requestV2, Draft: draftV2,
	})
	if err != nil {
		t.Fatalf("create adapter v2 proposal: %v", err)
	}
	recordRequiredChecks(t, service, proposalV2.ID, true)
	if _, err := service.Install(ctx, InstallInput{
		ProposalID: proposalV2.ID, ApprovalID: "approval-adapter-v2",
	}); err != nil {
		t.Fatalf("install adapter v2 proposal: %v", err)
	}
	currentV2, err := service.CurrentProposal(ctx, SubjectKindAdapter, "custom-mail-adapter")
	if err != nil {
		t.Fatalf("resolve installed adapter v2 proposal: %v", err)
	}
	assertCurrentAdapterArtifact(t, currentV2, proposalV2, "return \"v2\"")

	if _, err := service.Rollback(ctx, RollbackInput{
		SubjectKind: SubjectKindAdapter, SubjectID: "custom-mail-adapter",
		ApprovalID: "approval-adapter-rollback",
	}); err != nil {
		t.Fatalf("roll back adapter proposal: %v", err)
	}
	rolledBack, err := service.CurrentProposal(ctx, SubjectKindAdapter, "custom-mail-adapter")
	if err != nil {
		t.Fatalf("resolve rolled-back adapter proposal: %v", err)
	}
	assertCurrentAdapterArtifact(t, rolledBack, proposalV1, "return \"v1\"")
}

func recordRequiredChecks(t *testing.T, service *Service, proposalID string, expectVerifiedBeforeLast bool) Proposal {
	t.Helper()
	checks := []CheckKind{CheckSchema, CheckFixtures, CheckContracts, CheckSecretScan}
	var proposal Proposal
	for index, kind := range checks {
		var err error
		proposal, err = service.RecordCheck(context.Background(), proposalID, requiredCheck(kind, string(rune('a'+index))))
		if err != nil {
			t.Fatalf("record %s check: %v", kind, err)
		}
		if index < len(checks)-1 && proposal.State != StateDraft {
			t.Fatalf("proposal verified before all required checks: %#v", proposal)
		}
	}
	if expectVerifiedBeforeLast && proposal.State != StateVerified {
		t.Fatalf("proposal without live probe was not verified: %#v", proposal)
	}
	return proposal
}

func requiredCheck(kind CheckKind, hashCharacter string) CheckInput {
	return CheckInput{
		Kind: kind, Passed: true,
		Evidence: []EvidenceRef{{
			Kind: string(kind), Name: string(kind) + "-fixture",
			SHA256: strings.Repeat(hashCharacter, 64),
		}},
	}
}

func siteProposalFixture(t *testing.T, version string) (promptpack.ProposalRequest, promptpack.ProposalDraft) {
	t.Helper()
	manifestBytes, err := os.ReadFile(filepath.Join("..", "..", "contracts", "examples", "v1", "valid", "site-manifest.json"))
	if err != nil {
		t.Fatalf("read site manifest fixture: %v", err)
	}
	var manifest map[string]any
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatalf("decode site manifest fixture: %v", err)
	}
	manifest["version"] = version
	content, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode site manifest fixture: %v", err)
	}
	artifactHash := sha256.Sum256(content)
	root := "registry/sites/fixture-new-api/" + version
	request := promptpack.ProposalRequest{
		SchemaVersion: "v1", RequestID: "request-site-" + strings.ReplaceAll(version, ".", "-"),
		Task: promptpack.TaskNewSite, SubjectID: "fixture-new-api",
		TargetURL: "https://site.invalid",
		Evidence: []promptpack.EvidenceItem{{
			ID: "served-settings", Source: "https://site.invalid/settings?remove=query#fragment",
			MediaType: "application/json", Content: `{"panelFamily":"new-api"}`,
		}},
		FixturePaths:         []string{"testdata/fixtures/sites/new-api.json"},
		AllowedArtifactRoots: []string{root},
	}
	pack, err := promptpack.NewBuilder().Build(request)
	if err != nil {
		t.Fatalf("build site prompt pack: %v", err)
	}
	draft := promptpack.ProposalDraft{
		SchemaVersion: "v1", RequestID: request.RequestID, Task: request.Task,
		SubjectID: request.SubjectID, Evidence: append([]promptpack.EvidenceIndexEntry(nil), pack.EvidenceIndex...),
		Artifacts: []promptpack.ProposalArtifact{{
			Kind: "site-manifest", Path: root + "/site-manifest.json",
			Content: string(content), SHA256: hex.EncodeToString(artifactHash[:]),
		}},
		Unknowns: []string{}, TestCommands: append([]string(nil), pack.TestCommands...),
		Acceptance: append([]string(nil), pack.AcceptanceCriteria...),
	}
	return request, draft
}

func connectorProposalFixture(t *testing.T, version string) (promptpack.ProposalRequest, promptpack.ProposalDraft) {
	t.Helper()
	manifestBytes, err := os.ReadFile(filepath.Join("..", "..", "contracts", "examples", "v1", "valid", "connector-manifest.json"))
	if err != nil {
		t.Fatalf("read connector manifest fixture: %v", err)
	}
	var manifest map[string]any
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatalf("decode connector manifest fixture: %v", err)
	}
	manifest["version"] = version
	content, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode connector manifest fixture: %v", err)
	}
	digest := sha256.Sum256(content)
	root := "registry/connectors/local-fixture-sink/" + version
	request := promptpack.ProposalRequest{
		SchemaVersion: "v1", RequestID: "request-connector-" + strings.ReplaceAll(version, ".", "-"),
		Task: promptpack.TaskCustomSink, SubjectID: "local-fixture-sink",
		Evidence: []promptpack.EvidenceItem{{
			ID: "connector-contract", Source: "contracts/examples/v1/valid/connector-manifest.json",
			MediaType: "application/json", Content: `{"fixture":true}`,
		}},
		FixturePaths:         []string{"contracts/examples/v1/valid/connector-manifest.json"},
		AllowedArtifactRoots: []string{root},
	}
	pack, err := promptpack.NewBuilder().Build(request)
	if err != nil {
		t.Fatalf("build connector prompt pack: %v", err)
	}
	return request, promptpack.ProposalDraft{
		SchemaVersion: "v1", RequestID: request.RequestID, Task: request.Task,
		SubjectID: request.SubjectID, Evidence: append([]promptpack.EvidenceIndexEntry(nil), pack.EvidenceIndex...),
		Artifacts: []promptpack.ProposalArtifact{{
			Kind: "connector-manifest", Path: root + "/connector-manifest.json",
			Content: string(content), SHA256: hex.EncodeToString(digest[:]),
		}},
		Unknowns: []string{}, TestCommands: append([]string(nil), pack.TestCommands...),
		Acceptance: append([]string(nil), pack.AcceptanceCriteria...),
	}
}

func adapterProposalFixture(
	t *testing.T,
	version string,
	implementation string,
) (promptpack.ProposalRequest, promptpack.ProposalDraft) {
	t.Helper()
	root := "registry/adapters/custom-mail-adapter/" + version
	request := promptpack.ProposalRequest{
		SchemaVersion: "v1", RequestID: "request-adapter-" + strings.ReplaceAll(version, ".", "-"),
		Task: promptpack.TaskMailAPI, SubjectID: "custom-mail-adapter",
		Evidence: []promptpack.EvidenceItem{{
			ID: "adapter-contract", Source: "testdata/fixtures/mail/api-messages.json",
			MediaType: "application/json", Content: `{"fixture":true}`,
		}},
		FixturePaths:         []string{"testdata/fixtures/mail/api-messages.json"},
		AllowedArtifactRoots: []string{root},
	}
	pack, err := promptpack.NewBuilder().Build(request)
	if err != nil {
		t.Fatalf("build adapter prompt pack: %v", err)
	}
	sourcePath := root + "/adapter/acquire.go"
	testPath := root + "/adapter/acquire_test.go"
	testContent := "package adapter\n\nfunc TestAcquire() {}\n"
	return request, promptpack.ProposalDraft{
		SchemaVersion: "v1", RequestID: request.RequestID, Task: request.Task,
		SubjectID: request.SubjectID, Evidence: append([]promptpack.EvidenceIndexEntry(nil), pack.EvidenceIndex...),
		Artifacts: []promptpack.ProposalArtifact{
			{
				Kind: "adapter-source", Path: sourcePath, Content: implementation,
				SHA256: artifactSHA256(implementation),
			},
			{
				Kind: "adapter-test", Path: testPath, Content: testContent,
				SHA256: artifactSHA256(testContent),
			},
		},
		Unknowns: []string{}, TestCommands: append([]string(nil), pack.TestCommands...),
		Acceptance: append([]string(nil), pack.AcceptanceCriteria...),
	}
}

func artifactSHA256(content string) string {
	digest := sha256.Sum256([]byte(content))
	return hex.EncodeToString(digest[:])
}

func assertCurrentAdapterArtifact(t *testing.T, current, want Proposal, wantContent string) {
	t.Helper()
	if current.ID != want.ID || current.ContentSHA256 != want.ContentSHA256 ||
		len(current.Document.Draft.Artifacts) != 2 ||
		current.Document.Draft.Artifacts[0].Content != wantContent {
		t.Fatalf("current adapter proposal=%#v want proposal=%q content=%q", current, want.ID, wantContent)
	}
}

func openRegistryTestService(t *testing.T) (*Service, *sql.DB) {
	t.Helper()
	databaseHandle, err := database.Open(context.Background(), filepath.Join(t.TempDir(), "registry.db"), database.Options{})
	if err != nil {
		t.Fatalf("open registry test database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	base := time.Date(2026, 7, 11, 22, 0, 0, 0, time.UTC)
	var tick int
	var identifier int
	service := NewService(databaseHandle, ServiceOptions{
		Now: func() time.Time {
			tick++
			return base.Add(time.Duration(tick) * time.Second)
		},
		NewID: func() string {
			identifier++
			return fmt.Sprintf("installation-%03d", identifier)
		},
	})
	return service, databaseHandle
}

func assertInstalledSiteVersion(t *testing.T, databaseHandle *sql.DB, want string) {
	t.Helper()
	var version, manifestJSON string
	if err := databaseHandle.QueryRowContext(context.Background(), `
		SELECT current_version, manifest_json FROM sites WHERE id = 'fixture-new-api'`,
	).Scan(&version, &manifestJSON); err != nil {
		t.Fatalf("load installed site: %v", err)
	}
	var manifest map[string]any
	if err := json.Unmarshal([]byte(manifestJSON), &manifest); err != nil {
		t.Fatalf("decode installed site manifest: %v", err)
	}
	if version != want || manifest["version"] != want {
		t.Fatalf("installed site version=%q manifest=%#v want %q", version, manifest, want)
	}
}

func cloneDraft(t *testing.T, draft promptpack.ProposalDraft) promptpack.ProposalDraft {
	t.Helper()
	encoded, err := json.Marshal(draft)
	if err != nil {
		t.Fatalf("encode draft clone: %v", err)
	}
	var cloned promptpack.ProposalDraft
	if err := json.Unmarshal(encoded, &cloned); err != nil {
		t.Fatalf("decode draft clone: %v", err)
	}
	return cloned
}
