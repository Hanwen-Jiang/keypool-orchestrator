package profiles

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func TestServicePersistsReferencesWithoutResolvingSecretValues(t *testing.T) {
	repository, databaseHandle, databasePath := openProfileTestRepository(t)
	resolvedValue := "fixture-resolved-value-never-persisted"
	t.Setenv("KEYPOOL_PROFILE_TEST_VALUE", resolvedValue)
	reference, err := secrets.ParseReference("env://KEYPOOL_PROFILE_TEST_VALUE")
	if err != nil {
		t.Fatalf("parse fixture reference: %v", err)
	}
	resolved, err := secrets.NewResolver(secrets.ResolverOptions{}).Resolve(context.Background(), reference)
	if err != nil || string(resolved) != resolvedValue {
		t.Fatalf("resolve fixture reference: value=%q error=%v", resolved, err)
	}
	secrets.Wipe(resolved)

	validatorCalled := false
	service := NewService(repository, ServiceOptions{
		Now: func() time.Time { return profileTestTime },
		Validator: ValidatorFunc(func(_ context.Context, config map[string]any) error {
			validatorCalled = true
			if config["adminKeyRef"] != reference.String() {
				return errors.New("validator did not receive the unresolved reference")
			}
			return nil
		}),
	})
	revision, err := service.CreateRevision(context.Background(), "fixture", "v1", map[string]any{
		"adminKeyRef": reference.String(),
		"protocol":    "mail-register",
	})
	if err != nil {
		t.Fatalf("create reference-only revision: %v", err)
	}
	if !validatorCalled {
		t.Fatal("profile validator was not called")
	}
	if strings.Contains(revision.ConfigJSON, resolvedValue) || !strings.Contains(revision.ConfigJSON, reference.String()) {
		t.Fatalf("stored config contains wrong secret representation: %s", revision.ConfigJSON)
	}
	if _, err := service.CreateRevision(context.Background(), "unsafe", "v1", map[string]any{
		"adminKeyRef": resolvedValue,
	}); err == nil || strings.Contains(err.Error(), resolvedValue) {
		t.Fatalf("plaintext secret validation error=%v", err)
	}

	var allConfigs string
	if err := databaseHandle.QueryRowContext(
		context.Background(),
		"SELECT group_concat(config_json, '') FROM profile_revisions",
	).Scan(&allConfigs); err != nil {
		t.Fatalf("query stored profile configs: %v", err)
	}
	if strings.Contains(allConfigs, resolvedValue) {
		t.Fatal("resolved value persisted in profile rows")
	}
	if _, err := databaseHandle.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		t.Fatalf("checkpoint profile database: %v", err)
	}
	for _, path := range []string{databasePath, databasePath + "-wal", databasePath + "-shm"} {
		data, err := os.ReadFile(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			t.Fatalf("read database artifact %s: %v", path, err)
		}
		if bytes.Contains(data, []byte(resolvedValue)) {
			t.Fatalf("resolved value persisted in database artifact %s", path)
		}
	}
}

func TestServicePreservesAbsentOptionalValues(t *testing.T) {
	repository, _, _ := openProfileTestRepository(t)
	service := NewService(repository, ServiceOptions{Now: func() time.Time { return profileTestTime }})
	revision, err := service.CreateRevision(context.Background(), "fixture", "v1", map[string]any{
		"protocol": "mail-register",
		"keyOptions": map[string]any{
			"nameTemplate": "fixture-{index}",
		},
	})
	if err != nil {
		t.Fatalf("create profile with absent optionals: %v", err)
	}
	var config map[string]any
	if err := json.Unmarshal([]byte(revision.ConfigJSON), &config); err != nil {
		t.Fatalf("decode stored config: %v", err)
	}
	keyOptions := config["keyOptions"].(map[string]any)
	for _, optional := range []string{"quota", "expiresAt", "modelLimit", "unlimited"} {
		if _, exists := keyOptions[optional]; exists {
			t.Fatalf("absent optional field %q was defaulted in %#v", optional, keyOptions)
		}
	}
}

func TestServiceRejectsConventionalPlaintextSecretFields(t *testing.T) {
	repository, _, _ := openProfileTestRepository(t)
	service := NewService(repository, ServiceOptions{Now: func() time.Time { return profileTestTime }})
	plainValue := strings.Repeat("x", 24)
	for _, field := range []string{
		"apiToken",
		"access_token",
		"clientSecret",
		"proxyPassword",
		"X-API-Key",
		"Authorization",
	} {
		t.Run(field, func(t *testing.T) {
			config := map[string]any{"protocol": "mail-register"}
			config[field] = plainValue
			_, err := service.CreateRevision(context.Background(), "unsafe-"+field, "v1", config)
			if err == nil {
				t.Fatalf("plaintext field %q was accepted", field)
			}
			if strings.Contains(err.Error(), plainValue) {
				t.Fatalf("plaintext field value leaked in validation error: %v", err)
			}
		})
	}
}

func TestServiceRequiresReferencesInsideSecretReferenceMaps(t *testing.T) {
	repository, databaseHandle, _ := openProfileTestRepository(t)
	service := NewService(repository, ServiceOptions{Now: func() time.Time { return profileTestTime }})
	plainValue := strings.Repeat("y", 24)
	_, err := service.CreateRevision(context.Background(), "unsafe-reference-map", "v1", map[string]any{
		"protocol": "gh-session",
		"keySecretRefs": map[string]any{
			"group-default": plainValue,
		},
	})
	if err == nil || strings.Contains(err.Error(), plainValue) {
		t.Fatalf("plaintext secret reference map error=%v", err)
	}
	var count int
	if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM profile_revisions").Scan(&count); err != nil {
		t.Fatalf("count rejected reference-map revisions: %v", err)
	}
	if count != 0 {
		t.Fatalf("plaintext reference-map revisions=%d want 0", count)
	}
	if _, err := service.CreateRevision(context.Background(), "safe-reference-map", "v1", map[string]any{
		"protocol": "gh-session",
		"keySecretRefs": map[string]any{
			"group-default": "env://KEYPOOL_SAFE_GROUP_DEFAULT",
			"group-team":    "file:///run/secrets/group-team",
		},
	}); err != nil {
		t.Fatalf("create reference-map revision: %v", err)
	}
}
