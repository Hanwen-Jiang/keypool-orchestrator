package resources

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
)

func TestApplyCreatePersistsOwnerOnlyArtifactReferenceIdempotently(t *testing.T) {
	fixture := newResourceStoreFixture(t)
	canonicalArtifactPath := fixture.writeArtifact(t, "artifacts/github-session.json")
	input := ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "github-session",
			ResourceID:   "github-session-fixture",
			Action:       "create",
			State:        "active",
			Data: map[string]any{
				"identityRef":             "identity-fixture",
				"storageStateArtifactRef": "artifacts/github-session.json",
			},
		}},
	}

	created, err := fixture.store.Apply(context.Background(), input)
	if err != nil {
		t.Fatalf("apply resource create: %v", err)
	}
	repeated, err := fixture.store.Apply(context.Background(), input)
	if err != nil {
		t.Fatalf("repeat resource create: %v", err)
	}
	if len(created) != 1 || len(repeated) != 1 || created[0].ID != repeated[0].ID {
		t.Fatalf("resource create results created=%#v repeated=%#v", created, repeated)
	}
	resource := created[0]
	if resource.Type != "github-session" ||
		resource.State != "active" ||
		resource.MaterialRef != "file://"+canonicalArtifactPath ||
		resource.SourceJobID != fixture.job.ID ||
		resource.SourceAttemptID != fixture.attempt.ID ||
		resource.ProfileRevisionID != "profile-resource-fixture" {
		t.Fatalf("created resource=%#v", resource)
	}
	var count int
	if err := fixture.database.QueryRow("SELECT COUNT(*) FROM resources").Scan(&count); err != nil {
		t.Fatalf("count resources: %v", err)
	}
	if count != 1 {
		t.Fatalf("resource rows=%d want 1", count)
	}
}

func TestApplyUpdateMergesDataAndPreservesMaterialReference(t *testing.T) {
	fixture := newResourceStoreFixture(t)
	canonicalArtifactPath := fixture.writeArtifact(t, "artifacts/github-session.json")
	created, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "github-session",
			ResourceID:   "github-session-update",
			Action:       "create",
			State:        "active",
			Data: map[string]any{
				"identityRef":             "identity-fixture",
				"storageStateArtifactRef": "artifacts/github-session.json",
				"consumedGroups":          []any{"group-old"},
			},
		}},
	})
	if err != nil {
		t.Fatalf("create update fixture resource: %v", err)
	}
	fixture.now = fixture.now.Add(time.Minute)
	updateInput := ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "github-session",
			ResourceID:   "github-session-update",
			Action:       "update",
			State:        "active",
			Data: map[string]any{
				"consumedGroups": []any{"group-new"},
				"consumedAt":     "2026-07-11T21:01:00Z",
			},
		}},
	}

	updated, err := fixture.store.Apply(context.Background(), updateInput)
	if err != nil {
		t.Fatalf("apply resource update: %v", err)
	}
	repeated, err := fixture.store.Apply(context.Background(), updateInput)
	if err != nil {
		t.Fatalf("repeat resource update: %v", err)
	}
	if len(updated) != 1 || len(repeated) != 1 {
		t.Fatalf("resource update results updated=%#v repeated=%#v", updated, repeated)
	}
	resource := updated[0]
	if resource.MaterialRef != "file://"+canonicalArtifactPath ||
		resource.Data["identityRef"] != "identity-fixture" ||
		resource.Data["storageStateArtifactRef"] != "artifacts/github-session.json" ||
		resource.Data["consumedAt"] != "2026-07-11T21:01:00Z" ||
		resource.CreatedAt != created[0].CreatedAt ||
		resource.UpdatedAt != fixture.now.Format(time.RFC3339Nano) ||
		resource.SourceJobID != created[0].SourceJobID ||
		resource.SourceAttemptID != created[0].SourceAttemptID {
		t.Fatalf("updated resource=%#v", resource)
	}
	groups, ok := resource.Data["consumedGroups"].([]any)
	if !ok || len(groups) != 1 || groups[0] != "group-new" {
		t.Fatalf("updated groups=%#v", resource.Data["consumedGroups"])
	}
	if repeated[0].UpdatedAt != resource.UpdatedAt {
		t.Fatalf("repeated update timestamp=%q want %q", repeated[0].UpdatedAt, resource.UpdatedAt)
	}
}

func TestApplyUpdateReplacesMaterialReferenceFromOwnerOnlyArtifact(t *testing.T) {
	fixture := newResourceStoreFixture(t)
	fixture.writeArtifact(t, "artifacts/github-session-old.json")
	_, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "github-session",
			ResourceID:   "github-session-refresh",
			Action:       "create",
			State:        "active",
			Data: map[string]any{
				"storageStateArtifactRef": "artifacts/github-session-old.json",
			},
		}},
	})
	if err != nil {
		t.Fatalf("create refresh fixture resource: %v", err)
	}
	newArtifactPath := fixture.writeArtifact(t, "artifacts/github-session-new.json")
	fixture.now = fixture.now.Add(time.Minute)

	updated, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "github-session",
			ResourceID:   "github-session-refresh",
			Action:       "update",
			State:        "active",
			Data: map[string]any{
				"storageStateArtifactRef": "artifacts/github-session-new.json",
				"refreshedAt":             "2026-07-11T21:01:00Z",
			},
		}},
	})
	if err != nil {
		t.Fatalf("apply resource material update: %v", err)
	}
	if len(updated) != 1 || updated[0].MaterialRef != "file://"+newArtifactPath {
		t.Fatalf("updated material resource=%#v", updated)
	}
}

func TestApplyQuarantineMarksResourceAndPreservesMaterial(t *testing.T) {
	fixture := newResourceStoreFixture(t)
	canonicalArtifactPath := fixture.writeArtifact(t, "artifacts/github-session.json")
	_, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "github-session",
			ResourceID:   "github-session-quarantine",
			Action:       "create",
			State:        "active",
			Data: map[string]any{
				"identityRef":             "identity-fixture",
				"storageStateArtifactRef": "artifacts/github-session.json",
			},
		}},
	})
	if err != nil {
		t.Fatalf("create quarantine fixture resource: %v", err)
	}
	fixture.now = fixture.now.Add(time.Minute)
	quarantineInput := ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "github-session",
			ResourceID:   "github-session-quarantine",
			Action:       "quarantine",
			State:        "suspended",
			Data: map[string]any{
				"reasonCode": "github_suspended",
			},
		}},
	}

	quarantined, err := fixture.store.Apply(context.Background(), quarantineInput)
	if err != nil {
		t.Fatalf("apply resource quarantine: %v", err)
	}
	fixture.now = fixture.now.Add(time.Minute)
	repeated, err := fixture.store.Apply(context.Background(), quarantineInput)
	if err != nil {
		t.Fatalf("repeat resource quarantine: %v", err)
	}
	if len(quarantined) != 1 || len(repeated) != 1 {
		t.Fatalf("resource quarantine results quarantined=%#v repeated=%#v", quarantined, repeated)
	}
	resource := quarantined[0]
	if resource.State != "suspended" ||
		resource.Data["identityRef"] != "identity-fixture" ||
		resource.Data["reasonCode"] != "github_suspended" ||
		resource.MaterialRef != "file://"+canonicalArtifactPath ||
		resource.QuarantinedAt != resourceTestTime.Add(time.Minute).Format(time.RFC3339Nano) ||
		resource.ReleasedAt != "" ||
		repeated[0].QuarantinedAt != resource.QuarantinedAt {
		t.Fatalf("quarantined resource=%#v repeated=%#v", resource, repeated[0])
	}
}

func TestApplyReleaseMarksResourceOnce(t *testing.T) {
	fixture := newResourceStoreFixture(t)
	_, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "mail-message",
			ResourceID:   "mail-message-release",
			Action:       "create",
			State:        "claimed",
			Data: map[string]any{
				"messageId": "message-fixture",
			},
		}},
	})
	if err != nil {
		t.Fatalf("create release fixture resource: %v", err)
	}
	fixture.now = fixture.now.Add(time.Minute)
	releaseInput := ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "mail-message",
			ResourceID:   "mail-message-release",
			Action:       "release",
			State:        "released",
			Data: map[string]any{
				"releaseReason": "consumed",
			},
		}},
	}

	released, err := fixture.store.Apply(context.Background(), releaseInput)
	if err != nil {
		t.Fatalf("apply resource release: %v", err)
	}
	fixture.now = fixture.now.Add(time.Minute)
	repeated, err := fixture.store.Apply(context.Background(), releaseInput)
	if err != nil {
		t.Fatalf("repeat resource release: %v", err)
	}
	if len(released) != 1 || len(repeated) != 1 {
		t.Fatalf("resource release results released=%#v repeated=%#v", released, repeated)
	}
	resource := released[0]
	if resource.State != "released" ||
		resource.Data["messageId"] != "message-fixture" ||
		resource.Data["releaseReason"] != "consumed" ||
		resource.ReleasedAt != resourceTestTime.Add(time.Minute).Format(time.RFC3339Nano) ||
		resource.QuarantinedAt != "" ||
		repeated[0].ReleasedAt != resource.ReleasedAt {
		t.Fatalf("released resource=%#v repeated=%#v", resource, repeated[0])
	}
}

func TestMailMessageIDsReturnsBoundedPermanentClaims(t *testing.T) {
	fixture := newResourceStoreFixture(t)
	updates := []contracts.ResourceUpdate{
		{
			ResourceType: "mail-message", ResourceID: "mail-message-claim-a",
			Action: "create", State: "claimed",
			Data: map[string]any{"mailboxResourceId": "mailbox-a", "messageId": "message-a"},
		},
		{
			ResourceType: "mail-message", ResourceID: "mail-message-claim-b",
			Action: "create", State: "released",
			Data: map[string]any{"mailboxResourceId": "mailbox-a", "messageId": "message-b"},
		},
		{
			ResourceType: "mail-message", ResourceID: "mail-message-other",
			Action: "create", State: "claimed",
			Data: map[string]any{"mailboxResourceId": "mailbox-b", "messageId": "message-other"},
		},
	}
	if _, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID: fixture.job.ID, AttemptID: fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture", RunDirectory: fixture.runDirectory,
		Updates: updates,
	}); err != nil {
		t.Fatalf("seed mail message claims: %v", err)
	}

	messageIDs, err := fixture.store.MailMessageIDs(context.Background(), "mailbox-a", 2)
	if err != nil {
		t.Fatalf("list mail message IDs: %v", err)
	}
	if len(messageIDs) != 2 || messageIDs[0] != "message-a" || messageIDs[1] != "message-b" {
		t.Fatalf("mail message IDs=%#v", messageIDs)
	}
	if _, err := fixture.store.MailMessageIDs(context.Background(), "mailbox-a", 1); err == nil {
		t.Fatal("mail message ID query accepted a truncated claim set")
	}
}

func TestApplyRejectsMismatchedAttemptProvenanceWithoutMutation(t *testing.T) {
	fixture := newResourceStoreFixture(t)
	created, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "github-session",
			ResourceID:   "github-session-provenance",
			Action:       "create",
			State:        "active",
			Data:         map[string]any{"classification": "original"},
		}},
	})
	if err != nil {
		t.Fatalf("create provenance fixture resource: %v", err)
	}
	other := createLeaseOwner(t, fixture, "f")

	_, err = fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             other.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "github-session",
			ResourceID:   "github-session-provenance",
			Action:       "update",
			State:        "login_required",
			Data:         map[string]any{"classification": "forged"},
		}},
	})
	if err == nil || !strings.Contains(err.Error(), "provenance") {
		t.Fatalf("mismatched provenance error=%v", err)
	}
	stored, err := loadResource(context.Background(), fixture.database, "github-session-provenance")
	if err != nil {
		t.Fatalf("load resource after rejected provenance: %v", err)
	}
	if stored.State != created[0].State || stored.Data["classification"] != "original" {
		t.Fatalf("resource changed after rejected provenance: %#v", stored)
	}
}

func TestApplyBatchConflictRollsBackEarlierMutation(t *testing.T) {
	fixture := newResourceStoreFixture(t)
	_, err := fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{{
			ResourceType: "github-session",
			ResourceID:   "github-session-batch",
			Action:       "create",
			State:        "active",
			Data:         map[string]any{"classification": "original"},
		}},
	})
	if err != nil {
		t.Fatalf("create batch fixture resource: %v", err)
	}
	fixture.now = fixture.now.Add(time.Minute)

	_, err = fixture.store.Apply(context.Background(), ApplyInput{
		JobID:             fixture.job.ID,
		AttemptID:         fixture.attempt.ID,
		ProfileRevisionID: "profile-resource-fixture",
		RunDirectory:      fixture.runDirectory,
		Updates: []contracts.ResourceUpdate{
			{
				ResourceType: "github-session",
				ResourceID:   "github-session-batch",
				Action:       "update",
				State:        "login_required",
				Data:         map[string]any{"classification": "changed"},
			},
			{
				ResourceType: "github-session",
				ResourceID:   "github-session-batch",
				Action:       "create",
				State:        "active",
				Data:         map[string]any{"classification": "conflicting-create"},
			},
		},
	})
	if err == nil || !strings.Contains(err.Error(), "conflicts") {
		t.Fatalf("batch conflict error=%v", err)
	}
	stored, err := loadResource(context.Background(), fixture.database, "github-session-batch")
	if err != nil {
		t.Fatalf("load resource after batch rollback: %v", err)
	}
	if stored.State != "active" || stored.Data["classification"] != "original" {
		t.Fatalf("resource changed after batch rollback: %#v", stored)
	}
}

func TestApplyRejectsUnsafeMaterialArtifactsWithoutPersisting(t *testing.T) {
	tests := []struct {
		name      string
		prepare   func(*testing.T, *resourceStoreFixture) string
		wantError string
	}{
		{
			name: "world readable",
			prepare: func(t *testing.T, fixture *resourceStoreFixture) string {
				relative := "artifacts/world-readable.json"
				fixture.writeArtifact(t, relative)
				if err := os.Chmod(filepath.Join(fixture.runDirectory, relative), 0o644); err != nil {
					t.Fatalf("make artifact world readable: %v", err)
				}
				return relative
			},
			wantError: "owner-only",
		},
		{
			name: "symlink",
			prepare: func(t *testing.T, fixture *resourceStoreFixture) string {
				target := fixture.writeArtifact(t, "artifacts/target.json")
				relative := "artifacts/session-link.json"
				if err := os.Symlink(target, filepath.Join(fixture.runDirectory, relative)); err != nil {
					t.Fatalf("create artifact symlink: %v", err)
				}
				return relative
			},
			wantError: "regular file",
		},
		{
			name: "path escape",
			prepare: func(t *testing.T, fixture *resourceStoreFixture) string {
				if err := os.MkdirAll(fixture.runDirectory, 0o700); err != nil {
					t.Fatalf("create run directory: %v", err)
				}
				outside := filepath.Join(filepath.Dir(fixture.runDirectory), "outside.json")
				if err := os.WriteFile(outside, []byte("{}"), 0o600); err != nil {
					t.Fatalf("write outside artifact: %v", err)
				}
				return "../outside.json"
			},
			wantError: "escapes run directory",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := newResourceStoreFixture(t)
			relative := test.prepare(t, fixture)
			_, err := fixture.store.Apply(context.Background(), ApplyInput{
				JobID:             fixture.job.ID,
				AttemptID:         fixture.attempt.ID,
				ProfileRevisionID: "profile-resource-fixture",
				RunDirectory:      fixture.runDirectory,
				Updates: []contracts.ResourceUpdate{{
					ResourceType: "github-session",
					ResourceID:   "github-session-unsafe",
					Action:       "create",
					State:        "active",
					Data: map[string]any{
						"storageStateArtifactRef": relative,
					},
				}},
			})
			if err == nil || !strings.Contains(err.Error(), test.wantError) {
				t.Fatalf("unsafe artifact error=%v want %q", err, test.wantError)
			}
			var count int
			if err := fixture.database.QueryRow("SELECT COUNT(*) FROM resources").Scan(&count); err != nil {
				t.Fatalf("count rejected resources: %v", err)
			}
			if count != 0 {
				t.Fatalf("rejected resource rows=%d want 0", count)
			}
		})
	}
}

type resourceStoreFixture struct {
	database     *sql.DB
	jobService   *jobs.Service
	store        *Store
	job          jobs.Job
	attempt      jobs.Attempt
	runDirectory string
	now          time.Time
}

func newResourceStoreFixture(t *testing.T) *resourceStoreFixture {
	t.Helper()
	fixture := &resourceStoreFixture{now: resourceTestTime}
	databasePath := filepath.Join(t.TempDir(), "resources.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open resource database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	fixture.database = databaseHandle
	clock := func() time.Time { return fixture.now }
	if _, err := databaseHandle.Exec(`
		INSERT INTO profile_revisions
			(id, profile_name, schema_version, config_json, content_sha256, created_at)
		VALUES ('profile-resource-fixture', 'resource-fixture', 'v1', '{}', ?, ?)`,
		strings.Repeat("a", 64),
		fixture.now.Format(time.RFC3339Nano),
	); err != nil {
		t.Fatalf("insert resource profile: %v", err)
	}
	fixture.jobService = jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: clock})
	fixture.job, err = fixture.jobService.CreateJob(context.Background(), jobs.CreateJobInput{
		IdempotencyKey:    strings.Repeat("b", 64),
		Protocol:          "gh-session",
		JobType:           "github.session.produce",
		ProfileRevisionID: "profile-resource-fixture",
		ResolvedConfig:    map[string]any{},
	})
	if err != nil {
		t.Fatalf("create resource job: %v", err)
	}
	fixture.attempt, err = fixture.jobService.StartAttempt(context.Background(), fixture.job.ID)
	if err != nil {
		t.Fatalf("start resource attempt: %v", err)
	}
	fixture.runDirectory = filepath.Join(t.TempDir(), "run")
	fixture.store = NewStore(databaseHandle, StoreOptions{Now: clock})
	return fixture
}

func (fixture *resourceStoreFixture) writeArtifact(t *testing.T, relative string) string {
	t.Helper()
	artifactPath := filepath.Join(fixture.runDirectory, filepath.FromSlash(relative))
	if err := os.MkdirAll(filepath.Dir(artifactPath), 0o700); err != nil {
		t.Fatalf("create resource artifact directory: %v", err)
	}
	if err := os.WriteFile(artifactPath, []byte(`{"fixture":"session"}`), 0o600); err != nil {
		t.Fatalf("write resource artifact: %v", err)
	}
	if err := os.Chmod(artifactPath, 0o600); err != nil {
		t.Fatalf("restrict resource artifact: %v", err)
	}
	canonicalArtifactPath, err := filepath.EvalSymlinks(artifactPath)
	if err != nil {
		t.Fatalf("resolve resource artifact path: %v", err)
	}
	return canonicalArtifactPath
}

var resourceTestTime = time.Date(2026, 7, 11, 21, 0, 0, 0, time.UTC)
