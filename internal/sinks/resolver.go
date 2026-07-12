package sinks

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type ProfileResolverOptions struct {
	SecretResolver secrets.Resolver
	Client         *http.Client
	Timeout        time.Duration
}

type ProfileResolver struct {
	database       *sql.DB
	secretResolver secrets.Resolver
	client         *http.Client
	timeout        time.Duration
}

const profileSinkRequestTimeout = 10 * time.Second

func NewProfileResolver(
	databaseHandle *sql.DB,
	options ProfileResolverOptions,
) (*ProfileResolver, error) {
	if databaseHandle == nil {
		return nil, fmt.Errorf("sink profile resolver database is required")
	}
	if options.SecretResolver == nil {
		return nil, fmt.Errorf("sink profile resolver secret resolver is required")
	}
	timeout := options.Timeout
	if timeout <= 0 || timeout > profileSinkRequestTimeout {
		timeout = profileSinkRequestTimeout
	}
	client := options.Client
	if client == nil {
		client = &http.Client{}
	}
	clonedClient := *client
	if clonedClient.Timeout <= 0 || clonedClient.Timeout > timeout {
		clonedClient.Timeout = timeout
	}
	clonedClient.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &ProfileResolver{
		database: databaseHandle, secretResolver: options.SecretResolver,
		client: &clonedClient, timeout: timeout,
	}, nil
}

func (resolver *ProfileResolver) Resolve(
	ctx context.Context,
	sinkID string,
	profileRevisionID string,
) (Sink, error) {
	if resolver == nil || resolver.database == nil || strings.TrimSpace(sinkID) == "" ||
		strings.TrimSpace(profileRevisionID) == "" || sinkID != strings.TrimSpace(sinkID) ||
		profileRevisionID != strings.TrimSpace(profileRevisionID) {
		return nil, invalidSinkConfig("sinks", "sink and profile revision IDs are required", nil)
	}
	profile, err := resolver.loadProfile(ctx, profileRevisionID)
	if err != nil {
		return nil, err
	}
	instanceKey := keyconfig.ProfileInstanceKey(sinkID)
	configured, err := selectedSinkConfig(profile, sinkID, instanceKey)
	if err != nil {
		return nil, err
	}
	manifest, implementation, err := resolver.loadManifest(ctx, sinkID)
	if err != nil {
		return nil, err
	}
	driver, _ := implementation["driver"].(string)
	switch driver {
	case "local", "sub2api", "any2api", "custom-http":
	case "":
		return nil, invalidSinkConfig("implementation.driver", "sink driver is required", nil)
	default:
		return nil, &workflow.TypedError{
			Category: workflow.ErrorUnsupportedCapability,
			Message:  "sink driver is unsupported",
			Field:    "implementation.driver",
		}
	}
	if err := contracts.ValidateV1("connector-manifest", manifest); err != nil {
		return nil, invalidSinkConfig("manifest", "sink manifest is invalid", err)
	}
	manifestID, _ := manifest["connectorId"].(string)
	if manifestID != sinkID {
		return nil, invalidSinkConfig("connectorId", "sink manifest identity does not match", nil)
	}
	contribution, err := keyconfig.ContributionFromConnector("sinks."+instanceKey, manifest)
	if err != nil {
		return nil, invalidSinkConfig("manifest", "sink manifest contribution is invalid", err)
	}
	if err := keyconfig.ValidateContributionValues([]keyconfig.Contribution{contribution}, profile); err != nil {
		return nil, invalidSinkConfig("sinks."+instanceKey, "sink profile configuration is invalid", err)
	}

	implementationType, _ := implementation["type"].(string)
	switch driver {
	case "local":
		if implementationType != "go" {
			return nil, invalidSinkConfig("implementation.type", "local sink requires the Go implementation", nil)
		}
		if _, exists := configured["encryption_key_ref"]; exists {
			return nil, &workflow.TypedError{
				Category: workflow.ErrorUnsupportedCapability,
				Message:  "encrypted local sink storage is not implemented",
				Field:    "sinks." + instanceKey + ".encryption_key_ref",
			}
		}
		directory, err := requiredSinkString(configured, "directory")
		if err != nil {
			return nil, invalidSinkConfig("sinks."+instanceKey+".directory", err.Error(), nil)
		}
		if !filepath.IsAbs(directory) {
			return nil, invalidSinkConfig(
				"sinks."+instanceKey+".directory",
				"local sink directory must be absolute",
				nil,
			)
		}
		sink, err := NewLocalSink(LocalOptions{Directory: directory})
		if err != nil {
			return nil, invalidSinkConfig("sinks."+instanceKey+".directory", "local sink configuration is invalid", err)
		}
		return sink, nil
	case "sub2api":
		if implementationType != "http" {
			return nil, invalidSinkConfig("implementation.type", "Sub2API sink requires the HTTP implementation", nil)
		}
		baseURL, err := requiredSinkString(configured, "base_url")
		if err != nil {
			return nil, invalidSinkConfig("sinks."+instanceKey+".base_url", err.Error(), nil)
		}
		adminKeyRef, err := requiredSinkString(configured, "admin_key_ref")
		if err != nil {
			return nil, invalidSinkConfig("sinks."+instanceKey+".admin_key_ref", err.Error(), nil)
		}
		sink, err := NewSub2APISink(Sub2APIOptions{
			BaseURL: baseURL, AdminKeyRef: adminKeyRef,
			SecretResolver: resolver.secretResolver, Client: resolver.client, Timeout: resolver.timeout,
		})
		if err != nil {
			return nil, invalidSinkConfig("sinks."+instanceKey, "Sub2API sink configuration is invalid", err)
		}
		return sink, nil
	case "any2api":
		if implementationType != "http" {
			return nil, invalidSinkConfig("implementation.type", "Any2API sink requires the HTTP implementation", nil)
		}
		baseURL, err := requiredSinkString(configured, "base_url")
		if err != nil {
			return nil, invalidSinkConfig("sinks."+instanceKey+".base_url", err.Error(), nil)
		}
		adminPasswordRef, err := requiredSinkString(configured, "admin_password_ref")
		if err != nil {
			return nil, invalidSinkConfig("sinks."+instanceKey+".admin_password_ref", err.Error(), nil)
		}
		sink, err := NewAny2APISink(Any2APIOptions{
			BaseURL: baseURL, AdminPasswordRef: adminPasswordRef,
			SecretResolver: resolver.secretResolver, Client: resolver.client, Timeout: resolver.timeout,
		})
		if err != nil {
			return nil, invalidSinkConfig("sinks."+instanceKey, "Any2API sink configuration is invalid", err)
		}
		return sink, nil
	case "custom-http":
		if implementationType != "http" {
			return nil, invalidSinkConfig("implementation.type", "custom sink requires the HTTP implementation", nil)
		}
		endpoint, err := requiredSinkString(configured, "endpoint")
		if err != nil {
			return nil, invalidSinkConfig("sinks."+instanceKey+".endpoint", err.Error(), nil)
		}
		authRef, err := optionalSinkString(configured, "auth_ref")
		if err != nil {
			return nil, invalidSinkConfig("sinks."+instanceKey+".auth_ref", err.Error(), nil)
		}
		sink, err := NewCustomHTTPSink(CustomHTTPOptions{
			Endpoint: endpoint, AuthRef: authRef,
			SecretResolver: resolver.secretResolver, Client: resolver.client, Timeout: resolver.timeout,
		})
		if err != nil {
			return nil, invalidSinkConfig("sinks."+instanceKey, "custom sink configuration is invalid", err)
		}
		return sink, nil
	default:
		return nil, &workflow.TypedError{
			Category: workflow.ErrorUnsupportedCapability,
			Message:  "sink driver is unsupported",
			Field:    "implementation.driver",
		}
	}
}

func (resolver *ProfileResolver) loadProfile(
	ctx context.Context,
	profileRevisionID string,
) (map[string]any, error) {
	var encoded string
	if err := resolver.database.QueryRowContext(ctx, `
		SELECT config_json FROM profile_revisions WHERE id = ?`, profileRevisionID,
	).Scan(&encoded); err != nil {
		return nil, invalidSinkConfig("profileRevisionId", "sink profile revision is unavailable", err)
	}
	var profile map[string]any
	if err := json.Unmarshal([]byte(encoded), &profile); err != nil || profile == nil {
		return nil, invalidSinkConfig("profileRevisionId", "sink profile revision is invalid", err)
	}
	if err := profiles.ValidatePersistentConfig(profile); err != nil {
		return nil, invalidSinkConfig("profileRevisionId", "sink profile revision contains invalid persistent configuration", err)
	}
	return profile, nil
}

func (resolver *ProfileResolver) loadManifest(
	ctx context.Context,
	sinkID string,
) (map[string]any, map[string]any, error) {
	var kind, version, encoded string
	if err := resolver.database.QueryRowContext(ctx, `
		SELECT kind, current_version, manifest_json FROM connectors WHERE id = ?`, sinkID,
	).Scan(&kind, &version, &encoded); err != nil {
		return nil, nil, invalidSinkConfig("sinks.selected", "selected sink is not installed", err)
	}
	if kind != "sink" {
		return nil, nil, invalidSinkConfig("sinks.selected", "selected connector is not a sink", nil)
	}
	var manifest map[string]any
	if err := json.Unmarshal([]byte(encoded), &manifest); err != nil || manifest == nil {
		return nil, nil, invalidSinkConfig("manifest", "installed sink manifest is invalid", err)
	}
	manifestVersion, _ := manifest["version"].(string)
	if manifestKind, _ := manifest["kind"].(string); manifestKind != "sink" || manifestVersion != version {
		return nil, nil, invalidSinkConfig("manifest", "installed sink manifest metadata does not match", nil)
	}
	implementation, ok := manifest["implementation"].(map[string]any)
	if !ok {
		return nil, nil, invalidSinkConfig("implementation", "sink implementation is invalid", nil)
	}
	return manifest, implementation, nil
}

func selectedSinkConfig(
	profile map[string]any,
	sinkID string,
	instanceKey string,
) (map[string]any, error) {
	rawSinks, exists := profile["sinks"]
	sinksConfig, ok := rawSinks.(map[string]any)
	if !exists || !ok {
		return nil, invalidSinkConfig("sinks", "profile sink configuration is required", nil)
	}
	rawSelected, exists := sinksConfig["selected"]
	selected, ok := rawSelected.([]any)
	if !exists || !ok || len(selected) == 0 {
		return nil, invalidSinkConfig("sinks.selected", "selected sinks must be a non-empty array", nil)
	}
	found := false
	seen := make(map[string]struct{}, len(selected))
	for _, rawID := range selected {
		identifier, ok := rawID.(string)
		if !ok || identifier == "" || identifier != strings.TrimSpace(identifier) {
			return nil, invalidSinkConfig("sinks.selected", "selected sink IDs are invalid", nil)
		}
		if _, duplicate := seen[identifier]; duplicate {
			return nil, invalidSinkConfig("sinks.selected", "selected sink IDs contain a duplicate", nil)
		}
		seen[identifier] = struct{}{}
		found = found || identifier == sinkID
	}
	if !found {
		return nil, invalidSinkConfig("sinks.selected", "delivery sink is not selected by the profile revision", nil)
	}
	configured, ok := sinksConfig[instanceKey].(map[string]any)
	if !ok {
		return nil, invalidSinkConfig("sinks."+instanceKey, "selected sink configuration is required", nil)
	}
	return configured, nil
}

func requiredSinkString(config map[string]any, field string) (string, error) {
	value, ok := config[field].(string)
	if !ok || value == "" || value != strings.TrimSpace(value) {
		return "", fmt.Errorf("sink field %s must be a non-empty string", field)
	}
	return value, nil
}

func optionalSinkString(config map[string]any, field string) (string, error) {
	value, exists := config[field]
	if !exists {
		return "", nil
	}
	text, ok := value.(string)
	if !ok || text == "" || text != strings.TrimSpace(text) {
		return "", fmt.Errorf("sink field %s must be a non-empty string or be omitted", field)
	}
	return text, nil
}

func invalidSinkConfig(field string, message string, cause error) error {
	if errors.Is(cause, context.Canceled) || errors.Is(cause, context.DeadlineExceeded) {
		return cause
	}
	return &workflow.TypedError{
		Category: workflow.ErrorInvalidConfig,
		Message:  message,
		Field:    field,
		Cause:    cause,
	}
}
