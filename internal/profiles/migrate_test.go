package profiles

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestMigratorAppliesDeterministicForwardOnlyChain(t *testing.T) {
	migrator, err := NewMigrator([]Migration{
		{
			FromVersion: "v1",
			ToVersion:   "v2",
			Apply: func(config map[string]any) (map[string]any, error) {
				config["nameTemplate"] = config["legacyName"]
				delete(config, "legacyName")
				return config, nil
			},
		},
		{
			FromVersion: "v2",
			ToVersion:   "v3",
			Apply: func(config map[string]any) (map[string]any, error) {
				config["naming"] = map[string]any{"template": config["nameTemplate"]}
				delete(config, "nameTemplate")
				return config, nil
			},
		},
	})
	if err != nil {
		t.Fatalf("create migrator: %v", err)
	}
	stored := `{"legacyName":"fixture-{index}","sink":{"adminKeyRef":"env://EXAMPLE_PANEL_ADMIN_KEY"}}`

	first, err := migrator.Migrate("v1", "v3", stored)
	if err != nil {
		t.Fatalf("migrate config: %v", err)
	}
	second, err := migrator.Migrate("v1", "v3", stored)
	if err != nil {
		t.Fatalf("repeat config migration: %v", err)
	}
	if first.ConfigJSON != second.ConfigJSON || first.ContentSHA256 != second.ContentSHA256 {
		t.Fatalf("migration was not deterministic:\n first=%#v\n second=%#v", first, second)
	}
	wantJSON := `{"naming":{"template":"fixture-{index}"},"sink":{"adminKeyRef":"env://EXAMPLE_PANEL_ADMIN_KEY"}}`
	if first.ConfigJSON != wantJSON || first.SchemaVersion != "v3" || len(first.Steps) != 2 {
		t.Fatalf("migration result=%#v want JSON %s", first, wantJSON)
	}
	if stored != `{"legacyName":"fixture-{index}","sink":{"adminKeyRef":"env://EXAMPLE_PANEL_ADMIN_KEY"}}` {
		t.Fatalf("stored input was mutated: %s", stored)
	}
	if _, err := migrator.Migrate("v3", "v1", first.ConfigJSON); err == nil || !strings.Contains(strings.ToLower(err.Error()), "forward") {
		t.Fatalf("backward migration error=%v", err)
	}
}

func TestMigratorRejectsCyclesAndNonDeterministicTransforms(t *testing.T) {
	if _, err := NewMigrator([]Migration{
		{FromVersion: "v1", ToVersion: "v2", Apply: identityMigration},
		{FromVersion: "v2", ToVersion: "v1", Apply: identityMigration},
	}); err == nil || !strings.Contains(strings.ToLower(err.Error()), "cycle") {
		t.Fatalf("migration cycle error=%v", err)
	}

	callCount := 0
	migrator, err := NewMigrator([]Migration{{
		FromVersion: "v1",
		ToVersion:   "v2",
		Apply: func(config map[string]any) (map[string]any, error) {
			callCount++
			config["callCount"] = callCount
			return config, nil
		},
	}})
	if err != nil {
		t.Fatalf("create nondeterministic migrator: %v", err)
	}
	if _, err := migrator.Migrate("v1", "v2", `{}`); err == nil || !strings.Contains(strings.ToLower(err.Error()), "deterministic") {
		t.Fatalf("nondeterministic migration error=%v", err)
	}
}

func TestReplayMigratesCopyWithoutRewritingStoredRevision(t *testing.T) {
	repository, _, _ := openProfileTestRepository(t)
	migrator, err := NewMigrator([]Migration{{
		FromVersion: "v1",
		ToVersion:   "v2",
		Apply: func(config map[string]any) (map[string]any, error) {
			config["newName"] = config["oldName"]
			delete(config, "oldName")
			return config, nil
		},
	}})
	if err != nil {
		t.Fatalf("create migrator: %v", err)
	}
	service := NewService(repository, ServiceOptions{
		Now:      func() time.Time { return profileTestTime },
		Migrator: migrator,
	})
	revision, err := service.CreateRevision(context.Background(), "fixture", "v1", map[string]any{"oldName": "fixture"})
	if err != nil {
		t.Fatalf("create stored revision: %v", err)
	}
	snapshot, err := service.Replay(context.Background(), revision.ID, "v2")
	if err != nil {
		t.Fatalf("replay migrated revision: %v", err)
	}
	if snapshot.ConfigJSON != `{"newName":"fixture"}` || snapshot.EffectiveSchemaVersion != "v2" {
		t.Fatalf("effective snapshot=%#v", snapshot)
	}
	stored, err := repository.GetRevision(context.Background(), revision.ID)
	if err != nil {
		t.Fatalf("reload stored revision: %v", err)
	}
	if stored.SchemaVersion != "v1" || stored.ConfigJSON != `{"oldName":"fixture"}` {
		t.Fatalf("stored revision was rewritten: %#v", stored)
	}
}

func TestGitHubFixtureModeMigrationOnlyAcceptsUnambiguousLegacyShapes(t *testing.T) {
	migrator, err := NewMigrator([]Migration{GitHubSessionModeMigration("v1", "v2")})
	if err != nil {
		t.Fatalf("create GitHub mode migrator: %v", err)
	}
	for name, githubSession := range map[string]map[string]any{
		"production": {
			"sessionId": "session-fixture", "sourceIdentityRef": "identity-fixture",
			"emailSecretRef": "env://FIXTURE_EMAIL", "passwordSecretRef": "env://FIXTURE_PASSWORD",
			"otpSecretRef": "env://FIXTURE_OTP", "lifecycleFixtureRef": "github-node/lifecycle.json",
		},
		"oauth": {
			"oauthFixtureRef": "github-node/oauth.json", "selectedGroupIds": []any{"group-default"},
			"keySecretRefs":     map[string]any{"group-default": "env://FIXTURE_KEY"},
			"connectorVersions": map[string]any{"github-node": "0.2.0"},
			"sinkId":            "sink-local", "sinkMapping": map[string]any{"groups": []any{"group-default"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			encoded, _ := json.Marshal(map[string]any{
				"protocol": "gh-session", "githubSession": githubSession,
			})
			first, err := migrator.Migrate("v1", "v2", string(encoded))
			if err != nil {
				t.Fatalf("migrate legacy %s profile: %v", name, err)
			}
			second, err := migrator.Migrate("v1", "v2", string(encoded))
			if err != nil || first.ConfigJSON != second.ConfigJSON || first.ContentSHA256 != second.ContentSHA256 {
				t.Fatalf("legacy %s migration is not deterministic", name)
			}
			var migrated map[string]any
			if err := json.Unmarshal([]byte(first.ConfigJSON), &migrated); err != nil {
				t.Fatalf("decode migrated %s profile: %v", name, err)
			}
			session := migrated["githubSession"].(map[string]any)
			if session["mode"] != "fixture" {
				t.Fatalf("migrated %s mode=%#v", name, session["mode"])
			}
		})
	}

	for name, githubSession := range map[string]map[string]any{
		"incomplete fixture": {"sessionId": "session-fixture"},
		"mixed fixture live": {
			"sessionId": "session-fixture", "sourceIdentityRef": "identity-fixture",
			"emailSecretRef": "env://FIXTURE_EMAIL", "passwordSecretRef": "env://FIXTURE_PASSWORD",
			"otpSecretRef": "env://FIXTURE_OTP", "lifecycleFixtureRef": "github-node/lifecycle.json",
			"browser": map[string]any{"headless": true, "proxyPolicy": "direct"},
		},
		"live like": {
			"sourceIdentityRef": "identity-live", "username": "live-user",
			"emailSecretRef": "env://LIVE_EMAIL", "passwordSecretRef": "env://LIVE_PASSWORD",
			"mailboxResourceId": "mailbox-live", "otp": map[string]any{"providerTask": "mail.otp.poll"},
			"browser": map[string]any{"headless": true, "proxyPolicy": "direct"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			encoded, _ := json.Marshal(map[string]any{
				"protocol": "gh-session", "githubSession": githubSession,
			})
			if _, err := migrator.Migrate("v1", "v2", string(encoded)); err == nil {
				t.Fatalf("ambiguous legacy GitHub profile was migrated")
			}
		})
	}
}

func identityMigration(config map[string]any) (map[string]any, error) {
	return config, nil
}
