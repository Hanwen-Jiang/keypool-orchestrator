package sinks

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

const (
	maxAny2APIResponseBytes = 1 << 20
	maxAny2APIRequestTime   = 10 * time.Second
	maxAny2APIJSONDepth     = 32
	any2APIAdminSessionPath = "/api/admin/auth/session"
)

type Any2APIOptions struct {
	BaseURL          string
	AdminPasswordRef string
	SecretResolver   secrets.Resolver
	Client           *http.Client
	Timeout          time.Duration
}

type Any2APISink struct {
	baseURL          string
	adminPasswordRef secrets.Reference
	resolver         secrets.Resolver
	client           *http.Client
	mutex            sync.Mutex
	sessionToken     []byte
}

type any2APIKiroAccount struct {
	ID                string `json:"id"`
	Name              string `json:"name"`
	AccessToken       string `json:"accessToken"`
	MachineID         string `json:"machineId"`
	PreferredEndpoint string `json:"preferredEndpoint"`
	Active            bool   `json:"active"`
	UpdatedAt         string `json:"updatedAt"`
}

type any2APIGrokToken struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	CookieToken string `json:"cookieToken"`
	Active      bool   `json:"active"`
	UpdatedAt   string `json:"updatedAt"`
}

type any2APICursorConfig struct {
	APIURL        string `json:"apiUrl"`
	ScriptURL     string `json:"scriptUrl"`
	Cookie        string `json:"cookie"`
	XIsHuman      string `json:"xIsHuman"`
	UserAgent     string `json:"userAgent"`
	Referer       string `json:"referer"`
	WebGLVendor   string `json:"webglVendor"`
	WebGLRenderer string `json:"webglRenderer"`
}

type any2APIChatGPTConfig struct {
	BaseURL string `json:"baseUrl"`
	Token   string `json:"token"`
}

type any2APIBlinkConfig struct {
	BaseURL            string `json:"baseUrl"`
	FirebaseRefreshURL string `json:"firebaseRefreshUrl"`
	RefreshToken       string `json:"refreshToken"`
	IDToken            string `json:"idToken"`
	SessionToken       string `json:"sessionToken"`
	WorkspaceSlug      string `json:"workspaceSlug"`
	ProjectID          string `json:"projectId"`
	ProxyURL           string `json:"proxyUrl"`
}

func NewAny2APISink(options Any2APIOptions) (*Any2APISink, error) {
	baseURL := strings.TrimSpace(options.BaseURL)
	parsed, err := url.Parse(baseURL)
	if err != nil || baseURL == "" || baseURL != options.BaseURL ||
		(parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, fmt.Errorf("Any2API base URL must be an absolute HTTP URL without credentials, query, or fragment")
	}
	passwordReference, err := secrets.ParseReference(options.AdminPasswordRef)
	if err != nil {
		return nil, fmt.Errorf("parse Any2API admin password reference: %w", err)
	}
	if options.SecretResolver == nil {
		return nil, fmt.Errorf("Any2API secret resolver is required")
	}
	timeout := options.Timeout
	if timeout <= 0 || timeout > maxAny2APIRequestTime {
		timeout = maxAny2APIRequestTime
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
	clonedClient.Jar = nil
	return &Any2APISink{
		baseURL: strings.TrimRight(baseURL, "/"), adminPasswordRef: passwordReference,
		resolver: options.SecretResolver, client: &clonedClient,
	}, nil
}

func (sink *Any2APISink) Health(ctx context.Context) error {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	var response struct {
		Authenticated bool `json:"authenticated"`
		User          struct {
			ID   string `json:"id"`
			Name string `json:"name"`
			Role string `json:"role"`
		} `json:"user"`
		ExpiresAt string `json:"expiresAt"`
	}
	found, err := sink.requestJSON(ctx, http.MethodGet, any2APIAdminSessionPath, nil, &response, false)
	if err != nil {
		return err
	}
	if !found || !response.Authenticated || response.User.ID == "" ||
		response.User.Name == "" || response.User.Role != "admin" || response.ExpiresAt == "" {
		return any2APITyped(workflow.ErrorFatal, "Any2API health response is invalid", "")
	}
	return nil
}

func (sink *Any2APISink) LookupDelivery(ctx context.Context, delivery Delivery) (bool, error) {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	mapping, reference, err := validateAny2APIDelivery(delivery)
	if err != nil {
		return false, err
	}
	if mapping.Cardinality == "collection" {
		return sink.lookupCollection(ctx, delivery, mapping, reference)
	}
	return sink.lookupSingleton(ctx, mapping, reference)
}

func (sink *Any2APISink) UpsertCredential(ctx context.Context, delivery Delivery) error {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	mapping, reference, err := validateAny2APIDelivery(delivery)
	if err != nil {
		return err
	}
	material, err := sink.resolveCredential(ctx, reference)
	if err != nil {
		return err
	}
	defer secrets.Wipe(material)
	if mapping.Cardinality == "collection" {
		return sink.createCollection(ctx, delivery.IdempotencyKey, mapping, material)
	}
	return sink.putSingleton(ctx, mapping, material)
}

func validateAny2APIDelivery(delivery Delivery) (decodedAny2APIMapping, secrets.Reference, error) {
	if delivery.Credential.ID == "" || !validSHA256(delivery.IdempotencyKey) {
		return decodedAny2APIMapping{}, secrets.Reference{}, any2APITyped(
			workflow.ErrorInvalidConfig, "Any2API delivery identity is invalid", "delivery",
		)
	}
	provider, _ := delivery.Mapping["provider"].(string)
	if provider != "" {
		if _, supported := any2APIProviderCardinality[provider]; !supported {
			return decodedAny2APIMapping{}, secrets.Reference{}, any2APITyped(
				workflow.ErrorUnsupportedCapability, "Any2API provider is unsupported", "mapping.provider",
			)
		}
	}
	mapping, err := decodeAny2APIMapping(delivery.Mapping)
	if err != nil {
		return decodedAny2APIMapping{}, secrets.Reference{}, any2APITyped(
			workflow.ErrorInvalidConfig, "Any2API delivery mapping is invalid", "mapping",
		)
	}
	reference, err := secrets.ParseReference(delivery.Credential.SecretRef)
	if err != nil {
		return decodedAny2APIMapping{}, secrets.Reference{}, any2APITyped(
			workflow.ErrorInvalidConfig, "Any2API upstream credential reference is invalid", "credential.secretRef",
		)
	}
	return mapping, reference, nil
}

func (sink *Any2APISink) lookupCollection(
	ctx context.Context,
	delivery Delivery,
	mapping decodedAny2APIMapping,
	reference secrets.Reference,
) (bool, error) {
	targetID := any2APIDeterministicID(mapping.Provider, delivery.IdempotencyKey)
	path := any2APICollectionDetailPath(mapping.Provider, targetID)
	switch mapping.Provider {
	case "kiro":
		var response struct {
			Account *any2APIKiroAccount `json:"account"`
		}
		found, err := sink.requestJSON(ctx, http.MethodGet, path, nil, &response, true)
		if err != nil || !found {
			return false, err
		}
		if err := validateAny2APIKiroAccount(response.Account, targetID); err != nil {
			return false, err
		}
		material, err := sink.resolveCredential(ctx, reference)
		if err != nil {
			return false, err
		}
		defer secrets.Wipe(material)
		if !constantTimeMaterialEqual(response.Account.AccessToken, material) {
			return false, any2APITyped(
				workflow.ErrorFatal, "Any2API deterministic target is occupied", "mapping.provider",
			)
		}
		return true, nil
	case "grok":
		var response struct {
			Token *any2APIGrokToken `json:"token"`
		}
		found, err := sink.requestJSON(ctx, http.MethodGet, path, nil, &response, true)
		if err != nil || !found {
			return false, err
		}
		if err := validateAny2APIGrokToken(response.Token, targetID); err != nil {
			return false, err
		}
		material, err := sink.resolveCredential(ctx, reference)
		if err != nil {
			return false, err
		}
		defer secrets.Wipe(material)
		if !constantTimeMaterialEqual(response.Token.CookieToken, material) {
			return false, any2APITyped(
				workflow.ErrorFatal, "Any2API deterministic target is occupied", "mapping.provider",
			)
		}
		return true, nil
	default:
		return false, any2APITyped(
			workflow.ErrorUnsupportedCapability, "Any2API collection provider is unsupported", "mapping.provider",
		)
	}
}

func (sink *Any2APISink) createCollection(
	ctx context.Context,
	idempotencyKey string,
	mapping decodedAny2APIMapping,
	material []byte,
) error {
	targetID := any2APIDeterministicID(mapping.Provider, idempotencyKey)
	materialText := strings.TrimSpace(string(material))
	if materialText == "" {
		return any2APITyped(workflow.ErrorInvalidConfig, "Any2API upstream credential is empty", "credential.secretRef")
	}
	switch mapping.Provider {
	case "kiro":
		request := map[string]any{
			"id": targetID, "name": mapping.Name, "accessToken": materialText,
			"machineId": any2APIDeterministicID("kiro-machine", idempotencyKey),
			"active":    mapping.Activate,
		}
		var response struct {
			Account *any2APIKiroAccount `json:"account"`
		}
		found, err := sink.requestJSON(
			ctx, http.MethodPost, "/admin/api/providers/kiro/accounts/create", request, &response, false,
		)
		if err != nil {
			return err
		}
		if !found {
			return any2APITyped(workflow.ErrorFatal, "Any2API create response is invalid", "")
		}
		if err := validateAny2APIKiroAccount(response.Account, targetID); err != nil {
			return err
		}
		if !constantTimeMaterialEqual(response.Account.AccessToken, material) {
			return any2APITyped(workflow.ErrorFatal, "Any2API create response does not match", "")
		}
		return nil
	case "grok":
		request := map[string]any{
			"id": targetID, "name": mapping.Name, "cookieToken": materialText, "active": mapping.Activate,
		}
		var response struct {
			Token *any2APIGrokToken `json:"token"`
		}
		found, err := sink.requestJSON(
			ctx, http.MethodPost, "/admin/api/providers/grok/tokens/create", request, &response, false,
		)
		if err != nil {
			return err
		}
		if !found {
			return any2APITyped(workflow.ErrorFatal, "Any2API create response is invalid", "")
		}
		if err := validateAny2APIGrokToken(response.Token, targetID); err != nil {
			return err
		}
		if !constantTimeMaterialEqual(response.Token.CookieToken, material) {
			return any2APITyped(workflow.ErrorFatal, "Any2API create response does not match", "")
		}
		return nil
	default:
		return any2APITyped(
			workflow.ErrorUnsupportedCapability, "Any2API collection provider is unsupported", "mapping.provider",
		)
	}
}

func (sink *Any2APISink) lookupSingleton(
	ctx context.Context,
	mapping decodedAny2APIMapping,
	reference secrets.Reference,
) (bool, error) {
	config, err := sink.getSingleton(ctx, mapping.Provider)
	if err != nil {
		return false, err
	}
	material, err := sink.resolveCredential(ctx, reference)
	if err != nil {
		return false, err
	}
	defer secrets.Wipe(material)
	expected, err := any2APISingletonCredential(mapping.Provider, material)
	if err != nil {
		return false, err
	}
	return constantTimeTextEqual(config[any2APICredentialField(mapping.Provider)], expected), nil
}

func (sink *Any2APISink) putSingleton(
	ctx context.Context,
	mapping decodedAny2APIMapping,
	material []byte,
) error {
	var config map[string]string
	var err error
	if mapping.SingletonPolicy == "merge" {
		config, err = sink.getSingleton(ctx, mapping.Provider)
		if err != nil {
			return err
		}
	} else {
		config, err = emptyAny2APISingletonConfig(mapping.Provider)
		if err != nil {
			return err
		}
	}
	credential, err := any2APISingletonCredential(mapping.Provider, material)
	if err != nil {
		return err
	}
	config[any2APICredentialField(mapping.Provider)] = credential
	written, err := sink.writeSingleton(ctx, mapping.Provider, config)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(written, config) {
		return any2APITyped(workflow.ErrorFatal, "Any2API singleton response does not match", "")
	}
	return nil
}

func (sink *Any2APISink) getSingleton(ctx context.Context, provider string) (map[string]string, error) {
	path := "/admin/api/providers/" + provider + "/config"
	switch provider {
	case "cursor":
		var response struct {
			Config *any2APICursorConfig `json:"config"`
		}
		found, err := sink.requestJSON(ctx, http.MethodGet, path, nil, &response, false)
		if err != nil {
			return nil, err
		}
		if !found || response.Config == nil {
			return nil, any2APITyped(workflow.ErrorFatal, "Any2API singleton response is invalid", "")
		}
		return cursorConfigMap(*response.Config), nil
	case "chatgpt":
		var response struct {
			Config *any2APIChatGPTConfig `json:"config"`
		}
		found, err := sink.requestJSON(ctx, http.MethodGet, path, nil, &response, false)
		if err != nil {
			return nil, err
		}
		if !found || response.Config == nil {
			return nil, any2APITyped(workflow.ErrorFatal, "Any2API singleton response is invalid", "")
		}
		return chatGPTConfigMap(*response.Config), nil
	case "blink":
		var response struct {
			Config *any2APIBlinkConfig `json:"config"`
		}
		found, err := sink.requestJSON(ctx, http.MethodGet, path, nil, &response, false)
		if err != nil {
			return nil, err
		}
		if !found || response.Config == nil {
			return nil, any2APITyped(workflow.ErrorFatal, "Any2API singleton response is invalid", "")
		}
		return blinkConfigMap(*response.Config), nil
	default:
		return nil, any2APITyped(
			workflow.ErrorUnsupportedCapability, "Any2API singleton provider is unsupported", "mapping.provider",
		)
	}
}

func (sink *Any2APISink) writeSingleton(
	ctx context.Context,
	provider string,
	config map[string]string,
) (map[string]string, error) {
	path := "/admin/api/providers/" + provider + "/config"
	switch provider {
	case "cursor":
		var response struct {
			Config *any2APICursorConfig `json:"config"`
		}
		found, err := sink.requestJSON(ctx, http.MethodPut, path, map[string]any{"config": config}, &response, false)
		if err != nil {
			return nil, err
		}
		if !found || response.Config == nil {
			return nil, any2APITyped(workflow.ErrorFatal, "Any2API singleton response is invalid", "")
		}
		return cursorConfigMap(*response.Config), nil
	case "chatgpt":
		var response struct {
			Config *any2APIChatGPTConfig `json:"config"`
		}
		found, err := sink.requestJSON(ctx, http.MethodPut, path, map[string]any{"config": config}, &response, false)
		if err != nil {
			return nil, err
		}
		if !found || response.Config == nil {
			return nil, any2APITyped(workflow.ErrorFatal, "Any2API singleton response is invalid", "")
		}
		return chatGPTConfigMap(*response.Config), nil
	case "blink":
		var response struct {
			Config *any2APIBlinkConfig `json:"config"`
		}
		found, err := sink.requestJSON(ctx, http.MethodPut, path, map[string]any{"config": config}, &response, false)
		if err != nil {
			return nil, err
		}
		if !found || response.Config == nil {
			return nil, any2APITyped(workflow.ErrorFatal, "Any2API singleton response is invalid", "")
		}
		return blinkConfigMap(*response.Config), nil
	default:
		return nil, any2APITyped(
			workflow.ErrorUnsupportedCapability, "Any2API singleton provider is unsupported", "mapping.provider",
		)
	}
}

func (sink *Any2APISink) resolveCredential(ctx context.Context, reference secrets.Reference) ([]byte, error) {
	material, err := sink.resolver.Resolve(ctx, reference)
	if err != nil {
		return nil, any2APITyped(
			workflow.ErrorInvalidConfig, "resolve Any2API upstream credential", "credential.secretRef",
		)
	}
	trimmed := bytes.TrimSpace(material)
	if len(trimmed) == 0 {
		secrets.Wipe(material)
		return nil, any2APITyped(
			workflow.ErrorInvalidConfig, "Any2API upstream credential is empty", "credential.secretRef",
		)
	}
	if len(trimmed) != len(material) {
		copy(material, trimmed)
		for index := len(trimmed); index < len(material); index++ {
			material[index] = 0
		}
		material = material[:len(trimmed)]
	}
	return material, nil
}

func (sink *Any2APISink) requestJSON(
	ctx context.Context,
	method string,
	path string,
	requestBody any,
	responseBody any,
	allowNotFound bool,
) (bool, error) {
	var encoded []byte
	var err error
	if requestBody != nil {
		encoded, err = json.Marshal(requestBody)
		if err != nil {
			return false, any2APITyped(workflow.ErrorInvalidConfig, "encode Any2API request", "mapping")
		}
		defer secrets.Wipe(encoded)
	}
	if len(sink.sessionToken) == 0 {
		if err := sink.login(ctx); err != nil {
			return false, err
		}
	}
	status, body, contentType, err := sink.do(ctx, method, path, encoded, true)
	if err != nil {
		return false, err
	}
	if status == http.StatusUnauthorized {
		secrets.Wipe(sink.sessionToken)
		sink.sessionToken = nil
		secrets.Wipe(body)
		if err := sink.login(ctx); err != nil {
			return false, err
		}
		status, body, contentType, err = sink.do(ctx, method, path, encoded, true)
		if err != nil {
			return false, err
		}
		if status == http.StatusUnauthorized {
			secrets.Wipe(body)
			return false, any2APITyped(
				workflow.ErrorInvalidConfig, "Any2API admin session was rejected", "admin_password_ref",
			)
		}
	}
	defer secrets.Wipe(body)
	if status == http.StatusNotFound && allowNotFound {
		var remoteError struct {
			Error string `json:"error"`
		}
		if err := decodeAny2APIJSON(contentType, body, &remoteError); err != nil || remoteError.Error == "" {
			return false, any2APITyped(workflow.ErrorFatal, "Any2API not-found response is invalid", "")
		}
		return false, nil
	}
	if status != http.StatusOK {
		return false, any2APIStatusError(status)
	}
	if err := decodeAny2APIJSON(contentType, body, responseBody); err != nil {
		return false, any2APITyped(workflow.ErrorFatal, "Any2API response JSON is invalid", "")
	}
	return true, nil
}

func (sink *Any2APISink) login(ctx context.Context) error {
	password, err := sink.resolver.Resolve(ctx, sink.adminPasswordRef)
	if err != nil {
		return any2APITyped(
			workflow.ErrorInvalidConfig, "resolve Any2API admin password", "admin_password_ref",
		)
	}
	defer secrets.Wipe(password)
	password = bytes.TrimSpace(password)
	if len(password) == 0 {
		return any2APITyped(workflow.ErrorInvalidConfig, "Any2API admin password is empty", "admin_password_ref")
	}
	encoded, err := json.Marshal(map[string]string{"password": string(password)})
	if err != nil {
		return any2APITyped(workflow.ErrorInvalidConfig, "encode Any2API login request", "admin_password_ref")
	}
	defer secrets.Wipe(encoded)
	status, body, contentType, err := sink.do(ctx, http.MethodPost, "/admin/api/login", encoded, false)
	if err != nil {
		return err
	}
	defer secrets.Wipe(body)
	if status != http.StatusOK {
		if status == http.StatusUnauthorized || status == http.StatusForbidden {
			return any2APITyped(workflow.ErrorInvalidConfig, "Any2API admin login was rejected", "admin_password_ref")
		}
		return any2APIStatusError(status)
	}
	var response struct {
		OK    bool   `json:"ok"`
		Token string `json:"token"`
	}
	if err := decodeAny2APIJSON(contentType, body, &response); err != nil ||
		!response.OK || !validAny2APISessionToken(response.Token) {
		return any2APITyped(workflow.ErrorFatal, "Any2API login response is invalid", "")
	}
	secrets.Wipe(sink.sessionToken)
	sink.sessionToken = []byte(response.Token)
	response.Token = ""
	return nil
}

func (sink *Any2APISink) do(
	ctx context.Context,
	method string,
	path string,
	body []byte,
	authenticated bool,
) (int, []byte, string, error) {
	request, err := http.NewRequestWithContext(ctx, method, sink.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, "", any2APITyped(workflow.ErrorInvalidConfig, "create Any2API request", "base_url")
	}
	request.Header.Set("accept", "application/json")
	if body != nil {
		request.Header.Set("content-type", "application/json")
	}
	if authenticated {
		request.Header.Set("authorization", "Bearer "+string(sink.sessionToken))
	}
	response, err := sink.client.Do(request)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, nil, "", ctxErr
		}
		return 0, nil, "", any2APITyped(workflow.ErrorTransientNetwork, "Any2API request failed", "")
	}
	defer response.Body.Close()
	encoded, err := io.ReadAll(io.LimitReader(response.Body, maxAny2APIResponseBytes+1))
	if err != nil {
		secrets.Wipe(encoded)
		return 0, nil, "", any2APITyped(workflow.ErrorTransientNetwork, "Any2API response read failed", "")
	}
	if len(encoded) > maxAny2APIResponseBytes {
		secrets.Wipe(encoded)
		return 0, nil, "", any2APITyped(workflow.ErrorFatal, "Any2API response is too large", "")
	}
	return response.StatusCode, encoded, response.Header.Get("content-type"), nil
}

func decodeAny2APIJSON(contentType string, body []byte, target any) error {
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil || mediaType != "application/json" || len(body) == 0 || target == nil {
		return fmt.Errorf("invalid Any2API JSON content type")
	}
	if err := rejectDuplicateAny2APIJSONKeys(body); err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return fmt.Errorf("Any2API response contains trailing JSON")
	}
	return nil
}

func rejectDuplicateAny2APIJSONKeys(body []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	root, err := decoder.Token()
	if err != nil {
		return err
	}
	if err := walkAny2APIJSONToken(decoder, root, 0); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return fmt.Errorf("Any2API response contains trailing JSON")
		}
		return err
	}
	return nil
}

func walkAny2APIJSONToken(decoder *json.Decoder, token json.Token, depth int) error {
	delimiter, compound := token.(json.Delim)
	if !compound {
		return nil
	}
	if depth >= maxAny2APIJSONDepth {
		return fmt.Errorf("Any2API response JSON is too deeply nested")
	}
	switch delimiter {
	case '{':
		seen := map[string]struct{}{}
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return fmt.Errorf("Any2API response object key is invalid")
			}
			if _, duplicate := seen[key]; duplicate {
				return fmt.Errorf("Any2API response contains a duplicate object key")
			}
			seen[key] = struct{}{}
			value, err := decoder.Token()
			if err != nil {
				return err
			}
			if err := walkAny2APIJSONToken(decoder, value, depth+1); err != nil {
				return err
			}
		}
		closing, err := decoder.Token()
		if err != nil || closing != json.Delim('}') {
			return fmt.Errorf("Any2API response object is incomplete")
		}
	case '[':
		for decoder.More() {
			value, err := decoder.Token()
			if err != nil {
				return err
			}
			if err := walkAny2APIJSONToken(decoder, value, depth+1); err != nil {
				return err
			}
		}
		closing, err := decoder.Token()
		if err != nil || closing != json.Delim(']') {
			return fmt.Errorf("Any2API response array is incomplete")
		}
	default:
		return fmt.Errorf("Any2API response delimiter is invalid")
	}
	return nil
}

func any2APIStatusError(status int) error {
	category := workflow.ErrorFatal
	if status == http.StatusRequestTimeout || status == http.StatusTooEarly ||
		status == http.StatusTooManyRequests ||
		(status >= http.StatusInternalServerError && status <= 599) {
		category = workflow.ErrorTransientNetwork
	}
	return any2APITyped(category, fmt.Sprintf("Any2API HTTP status %d", status), "")
}

func validAny2APISessionToken(token string) bool {
	if len(token) == 0 || len(token) > 4096 || token != strings.TrimSpace(token) {
		return false
	}
	for index := 0; index < len(token); index++ {
		if token[index] < 0x21 || token[index] > 0x7e {
			return false
		}
	}
	return true
}

func any2APITyped(category workflow.ErrorCategory, message string, field string) error {
	return &workflow.TypedError{Category: category, Message: message, Field: field}
}

func any2APIDeterministicID(provider string, idempotencyKey string) string {
	digest := sha256.Sum256([]byte("keypool.any2api.target/v1\x00" + provider + "\x00" + idempotencyKey))
	identifier := digest[:16]
	identifier[6] = (identifier[6] & 0x0f) | 0x80
	identifier[8] = (identifier[8] & 0x3f) | 0x80
	encoded := hex.EncodeToString(identifier)
	return encoded[0:8] + "-" + encoded[8:12] + "-" + encoded[12:16] + "-" + encoded[16:20] + "-" + encoded[20:32]
}

func any2APICollectionDetailPath(provider string, targetID string) string {
	escaped := url.PathEscape(targetID)
	if provider == "kiro" {
		return "/admin/api/providers/kiro/accounts/detail/" + escaped
	}
	return "/admin/api/providers/grok/tokens/detail/" + escaped
}

func validateAny2APIKiroAccount(account *any2APIKiroAccount, targetID string) error {
	if account == nil || account.ID != targetID || account.Name == "" || account.AccessToken == "" ||
		account.MachineID == "" || account.UpdatedAt == "" {
		return any2APITyped(workflow.ErrorFatal, "Any2API Kiro response is invalid", "")
	}
	if _, err := time.Parse(time.RFC3339Nano, account.UpdatedAt); err != nil {
		return any2APITyped(workflow.ErrorFatal, "Any2API Kiro response is invalid", "")
	}
	return nil
}

func validateAny2APIGrokToken(token *any2APIGrokToken, targetID string) error {
	if token == nil || token.ID != targetID || token.Name == "" || token.CookieToken == "" || token.UpdatedAt == "" {
		return any2APITyped(workflow.ErrorFatal, "Any2API Grok response is invalid", "")
	}
	if _, err := time.Parse(time.RFC3339Nano, token.UpdatedAt); err != nil {
		return any2APITyped(workflow.ErrorFatal, "Any2API Grok response is invalid", "")
	}
	return nil
}

func constantTimeMaterialEqual(remote string, local []byte) bool {
	return subtle.ConstantTimeCompare([]byte(strings.TrimSpace(remote)), local) == 1
}

func constantTimeTextEqual(left string, right string) bool {
	return subtle.ConstantTimeCompare([]byte(left), []byte(right)) == 1
}

func any2APISingletonCredential(provider string, material []byte) (string, error) {
	text := strings.TrimSpace(string(material))
	if text == "" {
		return "", any2APITyped(workflow.ErrorInvalidConfig, "Any2API upstream credential is empty", "credential.secretRef")
	}
	switch provider {
	case "cursor":
		return "WorkosCursorSessionToken=" + text, nil
	case "chatgpt", "blink":
		return text, nil
	default:
		return "", any2APITyped(
			workflow.ErrorUnsupportedCapability, "Any2API singleton provider is unsupported", "mapping.provider",
		)
	}
}

func any2APICredentialField(provider string) string {
	switch provider {
	case "cursor":
		return "cookie"
	case "chatgpt":
		return "token"
	case "blink":
		return "refreshToken"
	default:
		return ""
	}
}

func emptyAny2APISingletonConfig(provider string) (map[string]string, error) {
	switch provider {
	case "cursor":
		return cursorConfigMap(any2APICursorConfig{}), nil
	case "chatgpt":
		return chatGPTConfigMap(any2APIChatGPTConfig{}), nil
	case "blink":
		return blinkConfigMap(any2APIBlinkConfig{}), nil
	default:
		return nil, any2APITyped(
			workflow.ErrorUnsupportedCapability, "Any2API singleton provider is unsupported", "mapping.provider",
		)
	}
}

func cursorConfigMap(config any2APICursorConfig) map[string]string {
	return map[string]string{
		"apiUrl": config.APIURL, "scriptUrl": config.ScriptURL, "cookie": config.Cookie,
		"xIsHuman": config.XIsHuman, "userAgent": config.UserAgent, "referer": config.Referer,
		"webglVendor": config.WebGLVendor, "webglRenderer": config.WebGLRenderer,
	}
}

func chatGPTConfigMap(config any2APIChatGPTConfig) map[string]string {
	return map[string]string{"baseUrl": config.BaseURL, "token": config.Token}
}

func blinkConfigMap(config any2APIBlinkConfig) map[string]string {
	return map[string]string{
		"baseUrl": config.BaseURL, "firebaseRefreshUrl": config.FirebaseRefreshURL,
		"refreshToken": config.RefreshToken, "idToken": config.IDToken,
		"sessionToken": config.SessionToken, "workspaceSlug": config.WorkspaceSlug,
		"projectId": config.ProjectID, "proxyUrl": config.ProxyURL,
	}
}
