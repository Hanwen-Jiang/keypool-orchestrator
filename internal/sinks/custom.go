package sinks

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

const customSinkHTTPVersion = "keypool.sink-http/v1"

type CustomHTTPOptions struct {
	Endpoint       string
	AuthRef        string
	SecretResolver secrets.Resolver
	Client         *http.Client
	Timeout        time.Duration
}

type CustomHTTPSink struct {
	endpoint string
	authRef  *secrets.Reference
	resolver secrets.Resolver
	client   *http.Client
}

func NewCustomHTTPSink(options CustomHTTPOptions) (*CustomHTTPSink, error) {
	parsed, err := url.Parse(options.Endpoint)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil {
		return nil, fmt.Errorf("custom sink endpoint must be an absolute HTTP URL")
	}
	if options.SecretResolver == nil {
		return nil, fmt.Errorf("custom sink secret resolver is required")
	}
	var authRef *secrets.Reference
	if options.AuthRef != "" {
		parsedReference, err := secrets.ParseReference(options.AuthRef)
		if err != nil {
			return nil, fmt.Errorf("parse custom sink auth reference: %w", err)
		}
		authRef = &parsedReference
	}
	client := options.Client
	if client == nil {
		timeout := options.Timeout
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		client = &http.Client{Timeout: timeout}
	}
	return &CustomHTTPSink{
		endpoint: strings.TrimSpace(options.Endpoint),
		authRef:  authRef,
		resolver: options.SecretResolver,
		client:   client,
	}, nil
}

func (sink *CustomHTTPSink) Health(ctx context.Context) error {
	_, err := sink.call(ctx, "health", map[string]any{})
	return err
}

func (sink *CustomHTTPSink) DiscoverOptions(ctx context.Context) ([]SinkOption, error) {
	result, err := sink.call(ctx, "discover_options", map[string]any{})
	if err != nil {
		return nil, err
	}
	rawOptions, ok := result["options"].([]any)
	if !ok {
		return nil, fmt.Errorf("custom sink options response is invalid")
	}
	options := make([]SinkOption, 0, len(rawOptions))
	for _, rawOption := range rawOptions {
		option, ok := rawOption.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("custom sink option must be an object")
		}
		id := anyText(option["id"])
		name := anyText(option["name"])
		if id == "" || name == "" {
			return nil, fmt.Errorf("custom sink option identity is incomplete")
		}
		options = append(options, SinkOption{ID: id, Name: name})
	}
	return options, nil
}

func (sink *CustomHTTPSink) LookupDelivery(ctx context.Context, delivery Delivery) (bool, error) {
	key := delivery.IdempotencyKey
	if !validSHA256(key) {
		return false, fmt.Errorf("custom sink idempotency key must be SHA-256")
	}
	result, err := sink.call(ctx, "lookup", map[string]any{"idempotencyKey": key})
	if err != nil {
		return false, err
	}
	exists, ok := result["exists"].(bool)
	if !ok {
		return false, fmt.Errorf("custom sink lookup response is invalid")
	}
	return exists, nil
}

func (sink *CustomHTTPSink) UpsertCredential(ctx context.Context, delivery Delivery) error {
	if delivery.Credential.ID == "" {
		return fmt.Errorf("custom sink delivery has no committed credential")
	}
	reference, err := secrets.ParseReference(delivery.Credential.SecretRef)
	if err != nil {
		return fmt.Errorf("parse custom sink credential reference: %w", err)
	}
	secretValue, err := sink.resolver.Resolve(ctx, reference)
	if err != nil {
		return fmt.Errorf("resolve custom sink credential: %w", err)
	}
	defer secrets.Wipe(secretValue)
	params := map[string]any{
		"credential": map[string]any{
			"credentialId": delivery.Credential.ID,
			"siteId":       delivery.Credential.SiteID,
			"protocol":     delivery.Credential.Protocol,
			"platform":     delivery.Credential.Platform,
			"apiBaseUrl":   delivery.Credential.APIBaseURL,
			"payload":      customPublicPayload(delivery.Credential.Payload),
		},
		"secretValue":    strings.TrimSpace(string(secretValue)),
		"mapping":        delivery.Mapping,
		"idempotencyKey": delivery.IdempotencyKey,
	}
	_, err = sink.call(ctx, "upsert", params)
	return err
}

func customPublicPayload(payload map[string]any) map[string]any {
	public := map[string]any{}
	for _, name := range []string{
		"schemaVersion",
		"credentialId",
		"siteId",
		"apiBaseUrl",
		"platform",
		"protocolHints",
		"upstreamGroup",
		"models",
		"balance",
	} {
		if value, exists := payload[name]; exists {
			public[name] = value
		}
	}
	return public
}

func (sink *CustomHTTPSink) call(
	ctx context.Context,
	operation string,
	params map[string]any,
) (map[string]any, error) {
	envelope := map[string]any{
		"schemaVersion": customSinkHTTPVersion,
		"operation":     operation,
		"params":        params,
	}
	encoded, err := json.Marshal(envelope)
	if err != nil {
		return nil, fmt.Errorf("encode custom sink request: %w", err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, sink.endpoint, bytes.NewReader(encoded))
	if err != nil {
		return nil, fmt.Errorf("create custom sink request: %w", err)
	}
	request.Header.Set("accept", "application/json")
	request.Header.Set("content-type", "application/json")
	if sink.authRef != nil {
		authValue, err := sink.resolver.Resolve(ctx, *sink.authRef)
		if err != nil {
			return nil, fmt.Errorf("resolve custom sink auth credential: %w", err)
		}
		defer secrets.Wipe(authValue)
		request.Header.Set("authorization", "Bearer "+strings.TrimSpace(string(authValue)))
	}
	response, err := sink.client.Do(request)
	if err != nil {
		return nil, &workflow.TypedError{Category: workflow.ErrorTransientNetwork, Message: "custom sink request failed"}
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxSub2APIResponseBytes+1))
	if err != nil || len(body) > maxSub2APIResponseBytes {
		return nil, fmt.Errorf("custom sink response is invalid or too large")
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		category := workflow.ErrorFatal
		if response.StatusCode >= 500 {
			category = workflow.ErrorTransientNetwork
		}
		return nil, &workflow.TypedError{Category: category, Message: fmt.Sprintf("custom sink HTTP status %d", response.StatusCode)}
	}
	var decoded struct {
		SchemaVersion string         `json:"schemaVersion"`
		OK            bool           `json:"ok"`
		Result        map[string]any `json:"result"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		return nil, fmt.Errorf("decode custom sink response JSON")
	}
	if decoded.SchemaVersion != customSinkHTTPVersion {
		return nil, &workflow.TypedError{Category: workflow.ErrorUnsupportedCapability, Message: "custom sink protocol version is incompatible"}
	}
	if !decoded.OK || decoded.Result == nil {
		return nil, &workflow.TypedError{Category: workflow.ErrorFatal, Message: "custom sink rejected the request"}
	}
	return decoded.Result, nil
}
