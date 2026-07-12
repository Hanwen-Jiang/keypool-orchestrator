package managedai

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/llm"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

type ProfileClientResolverOptions struct {
	SecretResolver secrets.Resolver
	HTTPClient     *http.Client
}

type ProfileClientResolver struct {
	database       *sql.DB
	secretResolver secrets.Resolver
	httpClient     *http.Client
}

type profileLLMConfig struct {
	Protocol         llm.Protocol           `json:"protocol"`
	BaseURL          string                 `json:"base_url"`
	Model            string                 `json:"model"`
	Headers          map[string]string      `json:"headers,omitempty"`
	SecretHeaders    map[string]string      `json:"secret_headers,omitempty"`
	APIKeyRef        string                 `json:"api_key_ref,omitempty"`
	TimeoutMS        int64                  `json:"timeout_ms,omitempty"`
	MaxRequestBytes  int64                  `json:"max_request_bytes,omitempty"`
	MaxResponseBytes int64                  `json:"max_response_bytes,omitempty"`
	CustomProtocol   *profileCustomProtocol `json:"custom_protocol,omitempty"`
}

type profileCustomProtocol struct {
	Method          string                       `json:"method"`
	Path            string                       `json:"path"`
	RequestTemplate map[string]any               `json:"request_template"`
	Bindings        map[string]string            `json:"bindings"`
	Response        profileCustomResponseMapping `json:"response"`
}

type profileCustomResponseMapping struct {
	TextPointer         string `json:"text_pointer"`
	ModelPointer        string `json:"model_pointer,omitempty"`
	FinishReasonPointer string `json:"finish_reason_pointer,omitempty"`
	InputTokensPointer  string `json:"input_tokens_pointer,omitempty"`
	OutputTokensPointer string `json:"output_tokens_pointer,omitempty"`
}

func NewProfileClientResolver(
	databaseHandle *sql.DB,
	options ProfileClientResolverOptions,
) (*ProfileClientResolver, error) {
	if databaseHandle == nil || options.SecretResolver == nil {
		return nil, fmt.Errorf("managed AI profile database and secret resolver are required")
	}
	var client *http.Client
	if options.HTTPClient != nil {
		cloned := *options.HTTPClient
		client = &cloned
	}
	return &ProfileClientResolver{
		database: databaseHandle, secretResolver: options.SecretResolver, httpClient: client,
	}, nil
}

func (resolver *ProfileClientResolver) Resolve(
	ctx context.Context,
	profileRevisionID string,
) (llm.Client, error) {
	if resolver == nil || resolver.database == nil || resolver.secretResolver == nil ||
		profileRevisionID == "" || strings.TrimSpace(profileRevisionID) != profileRevisionID {
		return nil, fmt.Errorf("managed AI profile revision ID is required")
	}
	profile, err := resolver.loadProfile(ctx, profileRevisionID)
	if err != nil {
		return nil, err
	}
	connectorID, configured, err := selectedLLMConfiguration(profile)
	if err != nil {
		return nil, err
	}
	manifest, err := resolver.loadConnector(ctx, connectorID)
	if err != nil {
		return nil, err
	}
	contribution, err := keyconfig.ContributionFromConnector("llm", manifest)
	if err != nil {
		return nil, fmt.Errorf("validate installed LLM connector schema: %w", err)
	}
	if err := keyconfig.ValidateContributionValues([]keyconfig.Contribution{contribution}, profile); err != nil {
		return nil, fmt.Errorf("validate managed AI profile configuration: %w", err)
	}
	profileConfig, err := decodeProfileLLMConfig(configured)
	if err != nil {
		return nil, err
	}
	config, err := mapProfileLLMConfig(profileConfig)
	if err != nil {
		return nil, err
	}
	client, err := llm.NewClient(config, llm.ClientOptions{
		HTTPClient: resolver.httpClient, Resolver: resolver.secretResolver,
	})
	if err != nil {
		return nil, fmt.Errorf("configure managed AI client: %w", err)
	}
	return client, nil
}

func (resolver *ProfileClientResolver) loadProfile(
	ctx context.Context,
	profileRevisionID string,
) (map[string]any, error) {
	var encoded string
	if err := resolver.database.QueryRowContext(ctx, `
		SELECT config_json FROM profile_revisions WHERE id = ?`, profileRevisionID,
	).Scan(&encoded); err != nil {
		return nil, fmt.Errorf("load managed AI profile revision: %w", err)
	}
	profile, err := decodeManagedJSONObject([]byte(encoded))
	if err != nil {
		return nil, fmt.Errorf("decode managed AI profile revision: %w", err)
	}
	if err := profiles.ValidatePersistentConfig(profile); err != nil {
		return nil, fmt.Errorf("validate managed AI profile revision: %w", err)
	}
	return profile, nil
}

func (resolver *ProfileClientResolver) loadConnector(
	ctx context.Context,
	connectorID string,
) (map[string]any, error) {
	var kind, version, encoded string
	if err := resolver.database.QueryRowContext(ctx, `
		SELECT kind, current_version, manifest_json FROM connectors WHERE id = ?`, connectorID,
	).Scan(&kind, &version, &encoded); err != nil {
		return nil, fmt.Errorf("load selected managed AI connector: %w", err)
	}
	manifest, err := decodeManagedJSONObject([]byte(encoded))
	if err != nil {
		return nil, fmt.Errorf("decode installed managed AI connector: %w", err)
	}
	if err := contracts.ValidateV1("connector-manifest", manifest); err != nil {
		return nil, fmt.Errorf("validate installed managed AI connector: %w", err)
	}
	manifestID, _ := manifest["connectorId"].(string)
	manifestKind, _ := manifest["kind"].(string)
	manifestVersion, _ := manifest["version"].(string)
	if kind != "llm" || manifestID != connectorID || manifestKind != kind || manifestVersion != version {
		return nil, fmt.Errorf("installed managed AI connector metadata does not match")
	}
	implementation, ok := manifest["implementation"].(map[string]any)
	implementationType, _ := implementation["type"].(string)
	if !ok || implementationType != "http" {
		return nil, fmt.Errorf("installed managed AI connector must use the HTTP implementation")
	}
	capabilities, ok := manifest["capabilities"].([]any)
	if !ok {
		return nil, fmt.Errorf("installed managed AI connector capabilities are invalid")
	}
	hasCompletion := false
	for _, raw := range capabilities {
		capability, valid := raw.(string)
		if !valid {
			return nil, fmt.Errorf("installed managed AI connector capabilities are invalid")
		}
		hasCompletion = hasCompletion || capability == "llm.complete"
	}
	if !hasCompletion {
		return nil, fmt.Errorf("installed managed AI connector does not provide llm.complete")
	}
	return manifest, nil
}

func selectedLLMConfiguration(profile map[string]any) (string, map[string]any, error) {
	connectors, ok := profile["connectors"].(map[string]any)
	if !ok {
		return "", nil, fmt.Errorf("managed AI profile connectors are required")
	}
	connectorID, ok := connectors["llm"].(string)
	if !ok || connectorID == "" || strings.TrimSpace(connectorID) != connectorID {
		return "", nil, fmt.Errorf("managed AI profile must select one LLM connector")
	}
	configured, ok := profile["llm"].(map[string]any)
	if !ok {
		return "", nil, fmt.Errorf("managed AI profile LLM configuration is required")
	}
	return connectorID, configured, nil
}

func decodeProfileLLMConfig(configured map[string]any) (profileLLMConfig, error) {
	encoded, err := json.Marshal(configured)
	if err != nil {
		return profileLLMConfig{}, fmt.Errorf("encode managed AI profile configuration: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	var result profileLLMConfig
	if err := decoder.Decode(&result); err != nil {
		return profileLLMConfig{}, fmt.Errorf("decode managed AI profile configuration: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return profileLLMConfig{}, fmt.Errorf("managed AI profile configuration contains trailing data")
	}
	return result, nil
}

func mapProfileLLMConfig(configured profileLLMConfig) (llm.Config, error) {
	if configured.TimeoutMS != 0 && (configured.TimeoutMS < 100 || configured.TimeoutMS > 300000) {
		return llm.Config{}, fmt.Errorf("managed AI timeout is outside the supported range")
	}
	for _, limit := range []int64{configured.MaxRequestBytes, configured.MaxResponseBytes} {
		if limit != 0 && (limit < 1024 || limit > 4194304) {
			return llm.Config{}, fmt.Errorf("managed AI body limit is outside the supported range")
		}
	}
	config := llm.Config{
		Protocol: configured.Protocol, BaseURL: configured.BaseURL, Model: configured.Model,
		Headers: configured.Headers, Timeout: time.Duration(configured.TimeoutMS) * time.Millisecond,
		MaxRequestBytes: configured.MaxRequestBytes, MaxResponseBytes: configured.MaxResponseBytes,
	}
	if configured.APIKeyRef != "" {
		reference, err := secrets.ParseReference(configured.APIKeyRef)
		if err != nil {
			return llm.Config{}, fmt.Errorf("managed AI API key reference is invalid")
		}
		config.APIKeyRef = reference
	}
	if len(configured.SecretHeaders) != 0 {
		config.SecretHeaders = make(map[string]secrets.Reference, len(configured.SecretHeaders))
		for name, encoded := range configured.SecretHeaders {
			reference, err := secrets.ParseReference(encoded)
			if err != nil {
				return llm.Config{}, fmt.Errorf("managed AI secret header %q reference is invalid", name)
			}
			config.SecretHeaders[name] = reference
		}
	}
	if configured.CustomProtocol != nil {
		custom := configured.CustomProtocol
		config.Custom = &llm.CustomProtocol{
			Method: custom.Method, Path: custom.Path,
			RequestTemplate: custom.RequestTemplate, Bindings: custom.Bindings,
			Response: llm.CustomResponseMapping{
				TextPointer:         custom.Response.TextPointer,
				ModelPointer:        custom.Response.ModelPointer,
				FinishReasonPointer: custom.Response.FinishReasonPointer,
				InputTokensPointer:  custom.Response.InputTokensPointer,
				OutputTokensPointer: custom.Response.OutputTokensPointer,
			},
		}
	}
	return config, nil
}

func decodeManagedJSONObject(encoded []byte) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var result map[string]any
	if err := decoder.Decode(&result); err != nil {
		return nil, err
	}
	if result == nil {
		return nil, fmt.Errorf("JSON document must be an object")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("JSON document contains trailing data")
	}
	return result, nil
}
