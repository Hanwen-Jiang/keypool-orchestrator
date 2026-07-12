package siteoptions

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

const (
	defaultTimeout     = 10 * time.Second
	maxResponseBytes   = 1 << 20
	maxOptionIDBytes   = 256
	maxOptionNameBytes = 512
)

var newAPIUserIDPattern = regexp.MustCompile(`^[1-9][0-9]{0,19}$`)

type Options struct {
	SecretResolver secrets.Resolver
	Client         *http.Client
	Timeout        time.Duration
}

type declaration struct {
	adapter         string
	credentialField string
	identityField   string
	origin          string
	method          string
	path            string
}

type Discoverer struct {
	prefix       string
	panelFamily  string
	siteOrigin   string
	apiOrigin    string
	declarations map[string]declaration
	resolver     secrets.Resolver
	client       *http.Client
}

func NewDiscoverer(
	manifest map[string]any,
	prefix string,
	options Options,
) (*Discoverer, error) {
	if manifest == nil || prefix == "" || options.SecretResolver == nil {
		return nil, fmt.Errorf("site option manifest, prefix, and secret resolver are required")
	}
	origins, ok := manifest["origins"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("site option origins are required")
	}
	siteOrigin, err := absoluteHTTPOrigin(origins["site"])
	if err != nil {
		return nil, fmt.Errorf("site option site origin is invalid")
	}
	apiOrigin, err := absoluteHTTPOrigin(origins["api"])
	if err != nil {
		return nil, fmt.Errorf("site option API origin is invalid")
	}
	panelFamily, _ := manifest["panelFamily"].(string)
	endpoints, ok := manifest["endpoints"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("site option endpoints are required")
	}
	rawDiscovery, ok := manifest["optionDiscovery"].(map[string]any)
	if !ok || len(rawDiscovery) == 0 {
		return nil, unsupported("", "site manifest does not declare option discovery")
	}
	declarations := make(map[string]declaration, len(rawDiscovery))
	for _, kind := range []string{"groups", "models"} {
		raw, exists := rawDiscovery[kind]
		if !exists {
			continue
		}
		configured, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("site option %s declaration is invalid", kind)
		}
		endpointName, _ := configured["endpoint"].(string)
		adapter, _ := configured["adapter"].(string)
		origin, _ := configured["origin"].(string)
		credentialField, _ := configured["credentialField"].(string)
		identityField, _ := configured["identityField"].(string)
		rawEndpoint, endpointExists := endpoints[endpointName]
		endpoint, endpointValid := rawEndpoint.(map[string]any)
		method, _ := endpoint["method"].(string)
		path, _ := endpoint["path"].(string)
		if endpointName == "" || !endpointExists || !endpointValid || method != http.MethodGet ||
			!strings.HasPrefix(path, "/") || credentialField == "" ||
			(origin != "site" && origin != "api") {
			return nil, fmt.Errorf("site option %s declaration is incomplete", kind)
		}
		switch {
		case kind == "groups" && adapter == "new-api-session-groups" && identityField != "":
		case kind == "models" && adapter == "openai-bearer-models" && identityField == "":
		default:
			return nil, unsupported(prefix+"."+kind, "site option adapter is unsupported")
		}
		declarations[kind] = declaration{
			adapter: adapter, credentialField: credentialField, identityField: identityField, origin: origin,
			method: method, path: path,
		}
	}
	if len(declarations) != len(rawDiscovery) {
		return nil, unsupported(prefix, "site option kind is unsupported")
	}
	client := cloneHTTPClient(options)
	return &Discoverer{
		prefix: prefix, panelFamily: panelFamily, siteOrigin: siteOrigin, apiOrigin: apiOrigin,
		declarations: declarations, resolver: options.SecretResolver, client: client,
	}, nil
}

func (discoverer *Discoverer) Discover(
	ctx context.Context,
	source string,
	values map[string]any,
) ([]keyconfig.Option, error) {
	if discoverer == nil || discoverer.resolver == nil || discoverer.client == nil {
		return nil, fmt.Errorf("site option discoverer is not configured")
	}
	kind, found := strings.CutPrefix(source, discoverer.prefix+".")
	configured, exists := discoverer.declarations[kind]
	if !found || !exists || strings.Contains(kind, ".") {
		return nil, unsupported(source, "site option source is unsupported")
	}
	if discoverer.panelFamily != "new-api" {
		return nil, unsupported(source, "site family does not support this option adapter")
	}
	referenceValue, ok := lookupString(values, discoverer.prefix+"."+configured.credentialField)
	if !ok {
		return nil, invalid(source, "site option authentication reference is missing")
	}
	reference, err := secrets.ParseReference(referenceValue)
	if err != nil {
		return nil, invalid(source, "site option authentication reference is invalid")
	}
	credential, err := discoverer.resolver.Resolve(ctx, reference)
	if err != nil {
		return nil, invalid(source, "site option authentication reference cannot be resolved")
	}
	defer secrets.Wipe(credential)
	credentialText := strings.TrimSpace(string(credential))
	if credentialText == "" || strings.ContainsAny(credentialText, "\r\n") {
		return nil, invalid(source, "resolved site option authentication is invalid")
	}
	endpointOrigin := discoverer.apiOrigin
	if configured.origin == "site" {
		endpointOrigin = discoverer.siteOrigin
	}
	endpoint := strings.TrimRight(endpointOrigin, "/") + configured.path
	request, err := http.NewRequestWithContext(ctx, configured.method, endpoint, nil)
	if err != nil {
		return nil, invalid(source, "site option endpoint is invalid")
	}
	request.Header.Set("accept", "application/json")
	switch configured.adapter {
	case "new-api-session-groups":
		userID, ok := lookupString(values, discoverer.prefix+"."+configured.identityField)
		if !ok || !newAPIUserIDPattern.MatchString(userID) {
			return nil, invalid(source, "site option authenticated user ID is invalid")
		}
		request.Header.Set("cookie", credentialText)
		request.Header.Set("new-api-user", userID)
		request.Header.Set("origin", discoverer.siteOrigin)
		request.Header.Set("referer", strings.TrimRight(discoverer.siteOrigin, "/")+"/keys")
	case "openai-bearer-models":
		request.Header.Set("authorization", "Bearer "+credentialText)
	default:
		return nil, unsupported(source, "site option adapter is unsupported")
	}
	document, err := discoverer.request(request, source)
	if err != nil {
		return nil, err
	}
	var result []keyconfig.Option
	switch configured.adapter {
	case "new-api-session-groups":
		if success, known := document["success"].(bool); known && !success {
			return nil, fatal(source, "site option request was rejected")
		}
		result, err = parseNewAPIGroups(document)
	case "openai-bearer-models":
		result, err = parseOpenAIModels(document)
	}
	if err != nil {
		return nil, unsupported(source, "site option response has an unknown shape")
	}
	seen := make(map[string]struct{}, len(result))
	for index := range result {
		result[index].ID = strings.TrimSpace(result[index].ID)
		result[index].Name = strings.TrimSpace(result[index].Name)
		option := result[index]
		if !validOptionText(option.ID, maxOptionIDBytes) ||
			!validOptionText(option.Name, maxOptionNameBytes) {
			return nil, unsupported(source, "site option response has an unknown shape")
		}
		if reflectsCredential(option.ID, credentialText) || reflectsCredential(option.Name, credentialText) {
			return nil, unsupported(source, "site option response reflected authentication material")
		}
		if _, duplicate := seen[option.ID]; duplicate {
			return nil, unsupported(source, "site option response contains duplicate IDs")
		}
		seen[option.ID] = struct{}{}
	}
	sort.Slice(result, func(left, right int) bool {
		if result[left].ID == result[right].ID {
			return result[left].Name < result[right].Name
		}
		return result[left].ID < result[right].ID
	})
	return result, nil
}

func validOptionText(value string, maximumBytes int) bool {
	return value != "" && len(value) <= maximumBytes &&
		strings.IndexFunc(value, unicode.IsControl) == -1
}

func reflectsCredential(value, credential string) bool {
	return value == credential || (len(credential) >= 8 && strings.Contains(value, credential))
}

func (discoverer *Discoverer) request(
	request *http.Request,
	source string,
) (map[string]any, error) {
	response, err := discoverer.client.Do(request)
	if err != nil {
		return nil, &workflow.TypedError{
			Category: workflow.ErrorTransientNetwork,
			Message:  "site option request failed",
			Field:    source,
		}
	}
	defer response.Body.Close()
	encoded, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil || len(encoded) > maxResponseBytes {
		return nil, invalid(source, "site option response is invalid or too large")
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		category := workflow.ErrorFatal
		if response.StatusCode >= http.StatusInternalServerError {
			category = workflow.ErrorTransientNetwork
		}
		return nil, &workflow.TypedError{
			Category: category,
			Message:  fmt.Sprintf("site option HTTP status %d", response.StatusCode),
			Field:    source,
		}
	}
	var document map[string]any
	if err := json.Unmarshal(encoded, &document); err != nil || document == nil {
		return nil, unsupported(source, "site option response is not a supported JSON object")
	}
	return document, nil
}

func parseNewAPIGroups(document map[string]any) ([]keyconfig.Option, error) {
	success, ok := document["success"].(bool)
	if !ok || !success {
		return nil, fmt.Errorf("new-api group response was rejected")
	}
	switch data := document["data"].(type) {
	case map[string]any:
		options := make([]keyconfig.Option, 0, len(data))
		for id, raw := range data {
			name := id
			if item, ok := raw.(map[string]any); ok {
				name = firstText(item, "label", "desc", "description", "name")
				if name == "" {
					name = id
				}
			}
			options = append(options, keyconfig.Option{ID: strings.TrimSpace(id), Name: name})
		}
		return options, nil
	case []any:
		options := make([]keyconfig.Option, 0, len(data))
		for _, raw := range data {
			item, ok := raw.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("group item is invalid")
			}
			id := firstText(item, "value", "id", "groupId", "group_id", "name")
			name := firstText(item, "label", "desc", "description", "name")
			if name == "" {
				name = id
			}
			options = append(options, keyconfig.Option{ID: id, Name: name})
		}
		return options, nil
	default:
		return nil, fmt.Errorf("group data is invalid")
	}
}

func parseOpenAIModels(document map[string]any) ([]keyconfig.Option, error) {
	items, ok := document["data"].([]any)
	if !ok {
		return nil, fmt.Errorf("model data is invalid")
	}
	options := make([]keyconfig.Option, 0, len(items))
	for _, raw := range items {
		var id, name string
		switch item := raw.(type) {
		case string:
			id, name = strings.TrimSpace(item), strings.TrimSpace(item)
		case map[string]any:
			id = firstText(item, "id")
			name = firstText(item, "name")
			if name == "" {
				name = id
			}
		default:
			return nil, fmt.Errorf("model item is invalid")
		}
		options = append(options, keyconfig.Option{ID: id, Name: name})
	}
	return options, nil
}

func firstText(document map[string]any, fields ...string) string {
	for _, field := range fields {
		if value, ok := document[field].(string); ok && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func lookupString(values map[string]any, path string) (string, bool) {
	value, exists := keyconfig.Lookup(values, path)
	text, ok := value.(string)
	return strings.TrimSpace(text), exists && ok && strings.TrimSpace(text) != ""
}

func absoluteHTTPOrigin(raw any) (string, error) {
	text, ok := raw.(string)
	if !ok {
		return "", fmt.Errorf("origin must be a string")
	}
	parsed, err := url.Parse(text)
	if err != nil || parsed.Host == "" || parsed.User != nil ||
		(parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "", fmt.Errorf("origin must be an absolute HTTP URL")
	}
	return strings.TrimRight(text, "/"), nil
}

func cloneHTTPClient(options Options) *http.Client {
	limit := options.Timeout
	if limit <= 0 || limit > defaultTimeout {
		limit = defaultTimeout
	}
	client := options.Client
	if client == nil {
		client = http.DefaultClient
	}
	clone := *client
	if clone.Timeout <= 0 || clone.Timeout > limit {
		clone.Timeout = limit
	}
	clone.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &clone
}

func invalid(field, message string) error {
	return &workflow.TypedError{
		Category: workflow.ErrorInvalidConfig,
		Message:  message,
		Field:    field,
	}
}

func unsupported(field, message string) error {
	return &workflow.TypedError{
		Category: workflow.ErrorUnsupportedCapability,
		Message:  message,
		Field:    field,
	}
}

func fatal(field, message string) error {
	return &workflow.TypedError{
		Category: workflow.ErrorFatal,
		Message:  message,
		Field:    field,
	}
}
