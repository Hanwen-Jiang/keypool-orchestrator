package cli

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
)

const fixtureSinkManifestJSON = `{
  "schemaVersion":"v1",
  "connectorId":"sink-local",
  "kind":"sink",
  "version":"1.0.0",
  "implementation":{"type":"go","driver":"local"},
  "capabilities":["sink.health","sink.upsert-credential"],
  "configSchema":{"type":"object","additionalProperties":false,"required":["directory"],"properties":{"directory":{"type":"string"}}},
  "secretFields":[],
  "healthCheck":{"taskType":"sink.health","timeoutMs":5000}
}`

type fixtureProfileDefinition struct {
	name   string
	config map[string]any
}

func (app *application) bootstrapFixtures(
	ctx context.Context,
	databaseHandle *sql.DB,
	dataDirectory string,
) ([]string, error) {
	secretDirectory := filepath.Join(dataDirectory, "fixtures", "secrets")
	if err := ensureRestrictedDirectory(secretDirectory); err != nil {
		return nil, err
	}
	fixtureValues := map[string]string{
		"mail-address":            "fixture.user@recipient.invalid\n",
		"mail-account":            "fixture-account-value\n",
		"github-email":            "fixture.identity@example.invalid\n",
		"github-password":         "fixture-github-password\n",
		"github-otp":              "fixture-github-otp\n",
		"oauth-key":               "fixture-upstream-key\n",
		"github-session-material": "fixture-session-material\n",
	}
	references := make(map[string]string, len(fixtureValues))
	for name, value := range fixtureValues {
		path := filepath.Join(secretDirectory, name)
		if err := writeRestrictedAtomic(path, []byte(value)); err != nil {
			return nil, fmt.Errorf("write %s fixture value: %w", name, err)
		}
		references[name] = fileReference(path)
	}

	now := app.now().UTC()
	if err := installFixtureRegistry(ctx, databaseHandle, now); err != nil {
		return nil, err
	}
	definitions := fixtureProfileDefinitions(references, filepath.Join(dataDirectory, "local-sink"))
	repository := profiles.NewRepository(databaseHandle)
	service := profiles.NewService(repository, profiles.ServiceOptions{Now: app.now})
	revisions := make(map[string]profiles.Revision, len(definitions))
	for _, definition := range definitions {
		revision, err := ensureFixtureProfile(ctx, repository, service, definition)
		if err != nil {
			return nil, err
		}
		revisions[definition.name] = revision
	}
	if _, err := service.Default(ctx); errors.Is(err, sql.ErrNoRows) {
		if _, err := service.SetDefault(ctx, "fixture-mail", revisions["fixture-mail"].ID); err != nil {
			return nil, fmt.Errorf("set fixture default profile: %w", err)
		}
	} else if err != nil {
		return nil, fmt.Errorf("load existing default profile: %w", err)
	}
	if err := installFixtureSession(
		ctx,
		databaseHandle,
		revisions["fixture-github-production"],
		references["github-session-material"],
		now,
	); err != nil {
		return nil, err
	}
	return []string{"fixture-github", "fixture-github-production", "fixture-mail"}, nil
}

func fixtureProfileDefinitions(
	references map[string]string,
	localSinkDirectory string,
) []fixtureProfileDefinition {
	return []fixtureProfileDefinition{
		{
			name: "fixture-mail",
			config: map[string]any{
				"protocol": "mail-register",
				"sinks": map[string]any{
					"selected":   []any{"sink-local"},
					"sink-local": map[string]any{"directory": localSinkDirectory},
				},
				"run": map[string]any{
					"targetId": "fixture-new-api",
					"jobType":  "site.register",
				},
				"mailRegister": map[string]any{
					"mailboxResourceId": "mailbox-fixture",
					"sourceIdentityRef": "identity-fixture-mail",
					"addressSecretRef":  references["mail-address"],
					"accountSecretRef":  references["mail-account"],
					"mailFixtureRef":    "mail/otp-messages.json",
					"siteFixtureRef":    "sites/new-api.json",
					"selectedGroupId":   "gpt-pro",
					"keyOptions":        map[string]any{"name": "fixture-key"},
					"apiBaseURL":        "https://api.fixture-new-api.invalid/v1",
					"platform":          "openai",
					"siteVersion":       "1.0.0",
					"connectorVersions": map[string]any{"compatibility-python": "0.3.0"},
					"sinkId":            "sink-local",
					"sinkMapping":       map[string]any{"mode": "openai", "groups": []any{"gpt-pro"}},
				},
			},
		},
		{
			name: "fixture-github-production",
			config: map[string]any{
				"protocol": "gh-session",
				"run": map[string]any{
					"targetId": "github-session-stock",
					"jobType":  "github.session.produce",
				},
				"githubSession": map[string]any{
					"mode":                "fixture",
					"sessionId":           "github-session-fixture-produced",
					"sourceIdentityRef":   "identity-fixture-github",
					"emailSecretRef":      references["github-email"],
					"passwordSecretRef":   references["github-password"],
					"otpSecretRef":        references["github-otp"],
					"lifecycleFixtureRef": "github-node/github-lifecycle.json",
				},
			},
		},
		{
			name: "fixture-github",
			config: map[string]any{
				"protocol": "gh-session",
				"sinks": map[string]any{
					"selected":   []any{"sink-local"},
					"sink-local": map[string]any{"directory": localSinkDirectory},
				},
				"run": map[string]any{
					"targetId": "fixture-site",
					"jobType":  "site.oauth.consume",
				},
				"githubSession": map[string]any{
					"mode":             "fixture",
					"oauthFixtureRef":  "github-node/oauth-consume.json",
					"selectedGroupIds": []any{"group-default"},
					"keySecretRefs": map[string]any{
						"fixture.key.group-default": references["oauth-key"],
					},
					"connectorVersions": map[string]any{"github-node": "0.2.0"},
					"sinkId":            "sink-local",
					"sinkMapping":       map[string]any{"mode": "openai", "groups": []any{"group-default"}},
				},
			},
		},
	}
}

func ensureFixtureProfile(
	ctx context.Context,
	repository *profiles.Repository,
	service *profiles.Service,
	definition fixtureProfileDefinition,
) (profiles.Revision, error) {
	canonical, err := json.Marshal(definition.config)
	if err != nil {
		return profiles.Revision{}, fmt.Errorf("encode fixture profile %q: %w", definition.name, err)
	}
	existing, err := repository.ListRevisions(ctx, definition.name)
	if err != nil {
		return profiles.Revision{}, err
	}
	if len(existing) > 0 {
		if len(existing) != 1 || existing[0].SchemaVersion != "v1" || existing[0].ConfigJSON != string(canonical) {
			return profiles.Revision{}, fmt.Errorf("fixture profile name %q is already used by different content", definition.name)
		}
		return existing[0], nil
	}
	revision, err := service.CreateRevision(ctx, definition.name, "v1", definition.config)
	if err != nil {
		return profiles.Revision{}, fmt.Errorf("create fixture profile %q: %w", definition.name, err)
	}
	return revision, nil
}

func installFixtureRegistry(ctx context.Context, databaseHandle *sql.DB, now time.Time) error {
	connector, err := decodeJSONObject(fixtureSinkManifestJSON)
	if err != nil {
		return err
	}
	if err := contracts.ValidateV1("connector-manifest", connector); err != nil {
		return fmt.Errorf("validate fixture sink manifest: %w", err)
	}
	connectorJSON, err := json.Marshal(connector)
	if err != nil {
		return err
	}
	sites := []map[string]any{
		fixtureSiteManifest("fixture-new-api", "https://fixture-new-api.invalid", "https://api.fixture-new-api.invalid", []any{"password", "email-otp"}, true),
		fixtureSiteManifest("fixture-site", "https://fixture-site.invalid", "https://api.fixture-site.invalid", []any{"github-oauth"}, false),
	}
	timestamp := now.Format(time.RFC3339Nano)
	return database.WithTx(ctx, databaseHandle, func(transaction database.Tx) error {
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
			VALUES ('sink-local', 'sink', '1.0.0', ?, ?, ?)
			ON CONFLICT(id) DO NOTHING`, string(connectorJSON), timestamp, timestamp); err != nil {
			return fmt.Errorf("install fixture sink: %w", err)
		}
		var kind, version string
		if err := transaction.QueryRowContext(ctx, `
			SELECT kind, current_version FROM connectors WHERE id = 'sink-local'`,
		).Scan(&kind, &version); err != nil || kind != "sink" || version != "1.0.0" {
			return fmt.Errorf("fixture sink conflicts with installed connector: kind=%q version=%q error=%v", kind, version, err)
		}
		for _, site := range sites {
			if err := contracts.ValidateV1("site-manifest", site); err != nil {
				return fmt.Errorf("validate fixture site manifest: %w", err)
			}
			encoded, err := json.Marshal(site)
			if err != nil {
				return err
			}
			identifier, _ := site["siteId"].(string)
			if _, err := transaction.ExecContext(ctx, `
				INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
				VALUES (?, '1.0.0', ?, ?, ?)
				ON CONFLICT(id) DO NOTHING`, identifier, string(encoded), timestamp, timestamp); err != nil {
				return fmt.Errorf("install fixture site %q: %w", identifier, err)
			}
			var installedVersion string
			if err := transaction.QueryRowContext(ctx, `
				SELECT current_version FROM sites WHERE id = ?`, identifier,
			).Scan(&installedVersion); err != nil || installedVersion != "1.0.0" {
				return fmt.Errorf("fixture site %q conflicts with installed site: version=%q error=%v", identifier, installedVersion, err)
			}
		}
		return nil
	})
}

func fixtureSiteManifest(siteID, siteURL, apiURL string, authMethods []any, otpRequired bool) map[string]any {
	stage := "none"
	if otpRequired {
		stage = "register"
	}
	return map[string]any{
		"schemaVersion": "v1",
		"siteId":        siteID,
		"version":       "1.0.0",
		"origins":       map[string]any{"site": siteURL, "api": apiURL},
		"panelFamily":   "new-api",
		"registration":  map[string]any{"available": otpRequired},
		"authMethods":   authMethods,
		"otp": map[string]any{
			"required":                  otpRequired,
			"stage":                     stage,
			"addressSourceCapabilities": []any{},
			"messageSourceCapabilities": []any{},
			"senderDomains":             []any{},
			"subjectTerms":              []any{},
		},
		"challenges": []any{},
		"endpoints":  map[string]any{},
		"keyOptions": map[string]any{"type": "object", "properties": map[string]any{}},
		"probes":     map[string]any{"groups": true, "models": false, "balance": false, "keyHealth": false},
		"evidence":   []any{map[string]any{"source": "generated-artifact", "reference": "sanitized fixture bootstrap"}},
	}
}

func installFixtureSession(
	ctx context.Context,
	databaseHandle *sql.DB,
	productionRevision profiles.Revision,
	materialReference string,
	now time.Time,
) error {
	const jobID = "fixture-bootstrap-github-session-job"
	const attemptID = "fixture-bootstrap-github-session-attempt"
	digest := sha256.Sum256([]byte("keypool.fixture-bootstrap/github-session/v1"))
	timestamp := now.Format(time.RFC3339Nano)
	dataJSON := `{"fixtureBootstrap":true,"identityRef":"identity-fixture-github"}`
	err := database.WithTx(ctx, databaseHandle, func(transaction database.Tx) error {
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO jobs(
				id, idempotency_key, protocol, job_type, profile_revision_id, state,
				resolved_config_json, effective_schema_version, effective_config_sha256,
				created_at, updated_at, terminal_at
			)
			VALUES (?, ?, 'gh-session', 'fixture.bootstrap', ?, 'succeeded', '{}',
			        'v1', ?, ?, ?, ?)
			ON CONFLICT(id) DO NOTHING`,
			jobID, fmt.Sprintf("%x", digest[:]), productionRevision.ID,
			productionRevision.ContentSHA256, timestamp, timestamp, timestamp,
		); err != nil {
			return fmt.Errorf("insert fixture session provenance job: %w", err)
		}
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO attempts(
				id, job_id, attempt_number, state, worker_id, worker_version,
				created_at, started_at, finished_at
			)
			VALUES (?, ?, 1, 'succeeded', 'fixture-bootstrap', '1.0.0', ?, ?, ?)
			ON CONFLICT(id) DO NOTHING`, attemptID, jobID, timestamp, timestamp, timestamp); err != nil {
			return fmt.Errorf("insert fixture session provenance attempt: %w", err)
		}
		if _, err := transaction.ExecContext(ctx, `
			INSERT INTO resources(
				id, resource_type, state, data_json, material_ref, source_job_id,
				source_attempt_id, profile_revision_id, created_at, updated_at
			)
			VALUES ('fixture-github-session-bootstrap', 'github-session', 'active', ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO NOTHING`,
			dataJSON, materialReference, jobID, attemptID, productionRevision.ID, timestamp, timestamp,
		); err != nil {
			return fmt.Errorf("insert fixture GitHub session: %w", err)
		}
		var state, storedReference, revisionID string
		if err := transaction.QueryRowContext(ctx, `
			SELECT state, material_ref, profile_revision_id
			FROM resources
			WHERE id = 'fixture-github-session-bootstrap'`,
		).Scan(&state, &storedReference, &revisionID); err != nil {
			return fmt.Errorf("verify fixture GitHub session: %w", err)
		}
		if state != "active" || storedReference != materialReference || revisionID != productionRevision.ID {
			return fmt.Errorf("fixture GitHub session conflicts with persisted state")
		}
		return nil
	})
	if err != nil {
		return err
	}
	return nil
}

func fileReference(path string) string {
	absolute, _ := filepath.Abs(path)
	return (&url.URL{Scheme: "file", Path: absolute}).String()
}
