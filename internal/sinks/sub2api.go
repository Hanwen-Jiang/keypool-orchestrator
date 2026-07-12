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

const maxSub2APIResponseBytes = 1 << 20

type Sub2APIOptions struct {
	BaseURL        string
	AdminKeyRef    string
	SecretResolver secrets.Resolver
	Client         *http.Client
	Timeout        time.Duration
}

type Sub2APISink struct {
	baseURL     string
	adminKeyRef secrets.Reference
	resolver    secrets.Resolver
	client      *http.Client
}

func NewSub2APISink(options Sub2APIOptions) (*Sub2APISink, error) {
	parsed, err := url.Parse(options.BaseURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil {
		return nil, fmt.Errorf("Sub2API base URL must be an absolute HTTP URL")
	}
	adminKeyRef, err := secrets.ParseReference(options.AdminKeyRef)
	if err != nil {
		return nil, fmt.Errorf("parse Sub2API admin key reference: %w", err)
	}
	if options.SecretResolver == nil {
		return nil, fmt.Errorf("Sub2API secret resolver is required")
	}
	client := options.Client
	if client == nil {
		timeout := options.Timeout
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		client = &http.Client{Timeout: timeout}
	}
	return &Sub2APISink{
		baseURL:     strings.TrimRight(options.BaseURL, "/"),
		adminKeyRef: adminKeyRef,
		resolver:    options.SecretResolver,
		client:      client,
	}, nil
}

func (sink *Sub2APISink) Health(ctx context.Context) error {
	_, err := sink.request(ctx, http.MethodGet, "health", nil, nil)
	return err
}

func (sink *Sub2APISink) DiscoverOptions(ctx context.Context) ([]SinkOption, error) {
	document, err := sink.request(ctx, http.MethodGet, "groups", url.Values{"page_size": {"50"}}, nil)
	if err != nil {
		return nil, err
	}
	items, err := sub2APIItems(document)
	if err != nil {
		return nil, fmt.Errorf("decode Sub2API groups: %w", err)
	}
	options := make([]SinkOption, 0, len(items))
	for _, item := range items {
		id := anyText(item["id"])
		name := anyText(item["name"])
		if id == "" || name == "" {
			return nil, fmt.Errorf("Sub2API group response has an unknown shape")
		}
		options = append(options, SinkOption{ID: id, Name: name})
	}
	return options, nil
}

func (sink *Sub2APISink) LookupDelivery(ctx context.Context, delivery Delivery) (bool, error) {
	key := delivery.IdempotencyKey
	if !validSHA256(key) {
		return false, fmt.Errorf("Sub2API idempotency key must be SHA-256")
	}
	document, err := sink.request(ctx, http.MethodGet, "accounts", url.Values{
		"page":            {"1"},
		"page_size":       {"1"},
		"idempotency_key": {key},
	}, nil)
	if err != nil {
		return false, err
	}
	items, err := sub2APIItems(document)
	if err != nil {
		return false, fmt.Errorf("decode Sub2API account lookup: %w", err)
	}
	for _, item := range items {
		extra, _ := item["extra"].(map[string]any)
		if extra != nil && anyText(extra["keypool_idempotency_key"]) == key {
			return true, nil
		}
	}
	return false, nil
}

func (sink *Sub2APISink) UpsertCredential(ctx context.Context, delivery Delivery) error {
	if delivery.Credential.ID == "" {
		return fmt.Errorf("Sub2API delivery has no committed credential")
	}
	mapping, err := decodeSub2APIMapping(delivery.Mapping)
	if err != nil {
		return err
	}
	reference, err := secrets.ParseReference(delivery.Credential.SecretRef)
	if err != nil {
		return fmt.Errorf("parse upstream credential reference: %w", err)
	}
	key, err := sink.resolver.Resolve(ctx, reference)
	if err != nil {
		return fmt.Errorf("resolve upstream credential for Sub2API: %w", err)
	}
	defer secrets.Wipe(key)
	keyText := strings.TrimSpace(string(key))
	if keyText == "" {
		return fmt.Errorf("resolved upstream credential is empty")
	}
	groupIDs := make([]any, 0, len(mapping.DestinationGroups))
	for _, group := range mapping.DestinationGroups {
		groupIDs = append(groupIDs, group.ID)
	}
	credentials := map[string]any{
		"api_key":  keyText,
		"base_url": delivery.Credential.APIBaseURL,
	}
	if len(mapping.ModelMapping) > 0 {
		credentials["model_mapping"] = mapping.ModelMapping
	}
	payload := map[string]any{
		"name":        mapping.Name,
		"platform":    sub2APIPlatform(mapping.UploadMode),
		"type":        "apikey",
		"credentials": credentials,
		"group_ids":   groupIDs,
		"status":      "active",
		"extra": map[string]any{
			"keypool_credential_id":   delivery.Credential.ID,
			"keypool_idempotency_key": delivery.IdempotencyKey,
			"source_site":             delivery.Credential.SiteID,
			"source_protocol":         delivery.Credential.Protocol,
			"source_group_id":         upstreamGroupID(delivery.Credential.Payload),
		},
	}
	copyMutableFields(payload, mapping.MutableFields)
	_, err = sink.request(ctx, http.MethodPost, "accounts", nil, payload)
	return err
}

func (sink *Sub2APISink) request(
	ctx context.Context,
	method string,
	path string,
	query url.Values,
	body map[string]any,
) (map[string]any, error) {
	adminKey, err := sink.resolver.Resolve(ctx, sink.adminKeyRef)
	if err != nil {
		return nil, fmt.Errorf("resolve Sub2API admin credential: %w", err)
	}
	defer secrets.Wipe(adminKey)
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encode Sub2API request: %w", err)
		}
		reader = bytes.NewReader(encoded)
	}
	endpoint := sink.baseURL + "/api/v1/admin/" + strings.TrimLeft(path, "/")
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
	if err != nil {
		return nil, fmt.Errorf("create Sub2API request: %w", err)
	}
	request.Header.Set("accept", "application/json")
	request.Header.Set("x-api-key", strings.TrimSpace(string(adminKey)))
	if body != nil {
		request.Header.Set("content-type", "application/json")
	}
	response, err := sink.client.Do(request)
	if err != nil {
		return nil, &workflow.TypedError{Category: workflow.ErrorTransientNetwork, Message: "Sub2API request failed"}
	}
	defer response.Body.Close()
	encoded, err := io.ReadAll(io.LimitReader(response.Body, maxSub2APIResponseBytes+1))
	if err != nil || len(encoded) > maxSub2APIResponseBytes {
		return nil, fmt.Errorf("Sub2API response body is invalid or too large")
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		category := workflow.ErrorFatal
		if response.StatusCode >= 500 {
			category = workflow.ErrorTransientNetwork
		}
		return nil, &workflow.TypedError{Category: category, Message: fmt.Sprintf("Sub2API HTTP status %d", response.StatusCode)}
	}
	var document map[string]any
	if err := json.Unmarshal(encoded, &document); err != nil {
		return nil, fmt.Errorf("decode Sub2API response JSON")
	}
	if code := anyText(document["code"]); code != "" && code != "0" {
		return nil, &workflow.TypedError{Category: workflow.ErrorFatal, Message: "Sub2API rejected the request"}
	}
	return document, nil
}

func sub2APIItems(document map[string]any) ([]map[string]any, error) {
	data := document["data"]
	if envelope, ok := data.(map[string]any); ok {
		data = envelope["items"]
	}
	rawItems, ok := data.([]any)
	if !ok {
		return nil, fmt.Errorf("response items are missing")
	}
	items := make([]map[string]any, 0, len(rawItems))
	for _, rawItem := range rawItems {
		item, ok := rawItem.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("response item is not an object")
		}
		items = append(items, item)
	}
	return items, nil
}

func anyText(value any) string {
	switch typed := value.(type) {
	case string:
		return strings.TrimSpace(typed)
	case float64:
		return fmt.Sprintf("%g", typed)
	case int:
		return fmt.Sprintf("%d", typed)
	default:
		return ""
	}
}

func sub2APIPlatform(uploadMode string) string {
	switch uploadMode {
	case "claude":
		return "anthropic"
	case "gemini":
		return "gemini"
	default:
		return "openai"
	}
}

func copyMutableFields(payload map[string]any, fields map[string]any) {
	translations := map[string]string{
		"concurrency": "concurrency",
		"priority":    "priority",
		"rate":        "rate_multiplier",
		"loadFactor":  "load_factor",
		"proxyPolicy": "proxy_policy",
		"schedulable": "schedulable",
	}
	for source, target := range translations {
		if value, exists := fields[source]; exists {
			payload[target] = value
		}
	}
}

func upstreamGroupID(payload map[string]any) string {
	group, _ := payload["upstreamGroup"].(map[string]any)
	return anyText(group["id"])
}
