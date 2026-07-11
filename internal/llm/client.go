package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

type Protocol string

const (
	ProtocolOpenAICompatible Protocol = "openai-compatible"
	ProtocolAnthropic        Protocol = "anthropic"
	ProtocolGemini           Protocol = "gemini"
	ProtocolCustomHTTP       Protocol = "custom-http"
)

const (
	defaultTimeout       = 30 * time.Second
	defaultRequestBytes  = 1 << 20
	defaultResponseBytes = 1 << 20
)

var (
	ErrRequestTooLarge  = errors.New("LLM request exceeds size limit")
	ErrResponseTooLarge = errors.New("LLM response exceeds size limit")
	ErrProtocol         = errors.New("LLM protocol error")
)

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type CompletionRequest struct {
	System          string
	Messages        []Message
	MaxOutputTokens int
	ResponseSchema  map[string]any
}

type Usage struct {
	InputTokens  int
	OutputTokens int
}

type Completion struct {
	Text         string
	Model        string
	FinishReason string
	Usage        Usage
}

type Config struct {
	Protocol         Protocol
	BaseURL          string
	Model            string
	Headers          map[string]string
	SecretHeaders    map[string]secrets.Reference
	APIKeyRef        secrets.Reference
	Timeout          time.Duration
	MaxRequestBytes  int64
	MaxResponseBytes int64
	Custom           *CustomProtocol
}

type ClientOptions struct {
	HTTPClient *http.Client
	Resolver   secrets.Resolver
}

type Client interface {
	Complete(context.Context, CompletionRequest) (Completion, error)
}

type client struct {
	config     Config
	httpClient *http.Client
	resolver   secrets.Resolver
}

type wireRequest struct {
	method  string
	path    string
	body    map[string]any
	headers http.Header
}

func NewClient(config Config, options ClientOptions) (Client, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	clonedConfig, err := cloneConfig(config)
	if err != nil {
		return nil, err
	}
	config = clonedConfig
	if config.Timeout <= 0 {
		config.Timeout = defaultTimeout
	}
	if config.MaxRequestBytes <= 0 {
		config.MaxRequestBytes = defaultRequestBytes
	}
	if config.MaxResponseBytes <= 0 {
		config.MaxResponseBytes = defaultResponseBytes
	}
	httpClient := &http.Client{}
	if options.HTTPClient != nil {
		cloned := *options.HTTPClient
		httpClient = &cloned
	}
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	if (config.APIKeyRef.Scheme != "" || len(config.SecretHeaders) != 0) && options.Resolver == nil {
		return nil, fmt.Errorf("LLM secret resolver is required for configured references")
	}
	return &client{config: config, httpClient: httpClient, resolver: options.Resolver}, nil
}

func validateConfig(config Config) error {
	if config.Model == "" || strings.TrimSpace(config.Model) != config.Model {
		return fmt.Errorf("LLM model is required without surrounding whitespace")
	}
	parsed, err := url.Parse(config.BaseURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return fmt.Errorf("LLM base URL must be an absolute HTTP URL without user info, query, or fragment")
	}
	switch config.Protocol {
	case ProtocolOpenAICompatible, ProtocolAnthropic, ProtocolGemini:
		if config.Custom != nil {
			return fmt.Errorf("custom protocol mapping is valid only for custom HTTP")
		}
	case ProtocolCustomHTTP:
		if err := validateCustomProtocol(config.Custom); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported LLM protocol %q", config.Protocol)
	}
	if config.Timeout < 0 || config.MaxRequestBytes < 0 || config.MaxResponseBytes < 0 {
		return fmt.Errorf("LLM timeout and body limits cannot be negative")
	}
	headerKinds := make(map[string]string, len(config.Headers)+len(config.SecretHeaders))
	for name, value := range config.Headers {
		if err := validateHeader(name, value); err != nil {
			return err
		}
		if sensitiveHeader(name) {
			return fmt.Errorf("LLM sensitive header %q must use a secret reference", name)
		}
		normalized := strings.ToLower(name)
		if previous, exists := headerKinds[normalized]; exists {
			return fmt.Errorf("LLM header %q duplicates a %s header", name, previous)
		}
		headerKinds[normalized] = "public"
	}
	for name, reference := range config.SecretHeaders {
		if err := validateHeader(name, "reference"); err != nil {
			return err
		}
		normalized := strings.ToLower(name)
		if previous, exists := headerKinds[normalized]; exists {
			return fmt.Errorf("LLM header %q conflicts with a %s header", name, previous)
		}
		if _, err := secrets.ParseReference(reference.String()); err != nil {
			return fmt.Errorf("LLM secret header %q has an invalid reference", name)
		}
		headerKinds[normalized] = "secret"
	}
	if config.APIKeyRef.Scheme != "" {
		if _, err := secrets.ParseReference(config.APIKeyRef.String()); err != nil {
			return fmt.Errorf("LLM API key has an invalid reference")
		}
		if name := providerAPIHeader(config.Protocol); name != "" {
			if previous, exists := headerKinds[strings.ToLower(name)]; exists {
				return fmt.Errorf("LLM provider API header %q conflicts with a %s header", name, previous)
			}
		}
	}
	return nil
}

func cloneConfig(config Config) (Config, error) {
	cloned := config
	if config.Headers != nil {
		cloned.Headers = make(map[string]string, len(config.Headers))
		for name, value := range config.Headers {
			cloned.Headers[name] = value
		}
	}
	if config.SecretHeaders != nil {
		cloned.SecretHeaders = make(map[string]secrets.Reference, len(config.SecretHeaders))
		for name, reference := range config.SecretHeaders {
			cloned.SecretHeaders[name] = reference
		}
	}
	if config.Custom != nil {
		custom := *config.Custom
		custom.Bindings = make(map[string]string, len(config.Custom.Bindings))
		for pointer, source := range config.Custom.Bindings {
			custom.Bindings[pointer] = source
		}
		encoded, err := json.Marshal(config.Custom.RequestTemplate)
		if err != nil {
			return Config{}, fmt.Errorf("encode custom request template: %w", err)
		}
		var template map[string]any
		if err := json.Unmarshal(encoded, &template); err != nil {
			return Config{}, fmt.Errorf("clone custom request template: %w", err)
		}
		custom.RequestTemplate = template
		cloned.Custom = &custom
	}
	return cloned, nil
}

func providerAPIHeader(protocol Protocol) string {
	switch protocol {
	case ProtocolOpenAICompatible:
		return "Authorization"
	case ProtocolAnthropic:
		return "X-Api-Key"
	case ProtocolGemini:
		return "X-Goog-Api-Key"
	default:
		return ""
	}
}

func validateHeader(name, value string) error {
	canonical := http.CanonicalHeaderKey(name)
	if canonical == "" || strings.ContainsAny(name, " \t\r\n:") || strings.ContainsAny(value, "\r\n") {
		return fmt.Errorf("LLM HTTP header is invalid")
	}
	return nil
}

func sensitiveHeader(name string) bool {
	normalized := strings.ToLower(strings.ReplaceAll(name, "-", ""))
	return strings.Contains(normalized, "authorization") ||
		strings.Contains(normalized, "apikey") ||
		strings.Contains(normalized, "token") ||
		strings.Contains(normalized, "secret") ||
		strings.Contains(normalized, "cookie")
}

func (instance *client) Complete(ctx context.Context, request CompletionRequest) (Completion, error) {
	if err := validateCompletionRequest(request); err != nil {
		return Completion{}, err
	}
	wire, err := instance.buildRequest(request)
	if err != nil {
		return Completion{}, err
	}
	encoded, err := json.Marshal(wire.body)
	if err != nil {
		return Completion{}, fmt.Errorf("encode LLM request: %w", err)
	}
	if int64(len(encoded)) > instance.config.MaxRequestBytes {
		return Completion{}, ErrRequestTooLarge
	}
	endpoint, err := endpointURL(instance.config.BaseURL, wire.path)
	if err != nil {
		return Completion{}, err
	}
	requestContext, cancel := context.WithTimeout(ctx, instance.config.Timeout)
	defer cancel()
	httpRequest, err := http.NewRequestWithContext(
		requestContext,
		wire.method,
		endpoint,
		strings.NewReader(string(encoded)),
	)
	if err != nil {
		return Completion{}, fmt.Errorf("create LLM request: %w", err)
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	for name, values := range wire.headers {
		for _, value := range values {
			httpRequest.Header.Add(name, value)
		}
	}
	redactor := secrets.NewRedactor()
	if err := instance.applyHeaders(requestContext, httpRequest.Header, redactor); err != nil {
		return Completion{}, err
	}
	response, err := instance.httpClient.Do(httpRequest)
	if err != nil {
		return Completion{}, fmt.Errorf("LLM request failed: %w", err)
	}
	defer response.Body.Close()
	responseBody, err := readBounded(response.Body, instance.config.MaxResponseBytes)
	if err != nil {
		return Completion{}, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return Completion{}, protocolStatusError(response.StatusCode, responseBody, redactor)
	}
	completion, err := instance.decodeResponse(responseBody)
	if err != nil {
		return Completion{}, fmt.Errorf("%w: %s", ErrProtocol, redactor.RedactString(err.Error()))
	}
	return redactCompletion(completion, redactor), nil
}

func validateCompletionRequest(request CompletionRequest) error {
	if len(request.Messages) == 0 {
		return fmt.Errorf("LLM completion requires at least one message")
	}
	if request.MaxOutputTokens < 0 {
		return fmt.Errorf("LLM max output tokens cannot be negative")
	}
	for _, message := range request.Messages {
		if (message.Role != "user" && message.Role != "assistant") || message.Content == "" {
			return fmt.Errorf("LLM messages require user/assistant roles and non-empty content")
		}
	}
	return nil
}

func (instance *client) buildRequest(request CompletionRequest) (wireRequest, error) {
	switch instance.config.Protocol {
	case ProtocolOpenAICompatible:
		return buildOpenAIRequest(instance.config, request), nil
	case ProtocolAnthropic:
		return buildAnthropicRequest(instance.config, request), nil
	case ProtocolGemini:
		return buildGeminiRequest(instance.config, request), nil
	case ProtocolCustomHTTP:
		return buildCustomRequest(instance.config, request)
	default:
		return wireRequest{}, fmt.Errorf("unsupported LLM protocol %q", instance.config.Protocol)
	}
}

func (instance *client) decodeResponse(body []byte) (Completion, error) {
	switch instance.config.Protocol {
	case ProtocolOpenAICompatible:
		return decodeOpenAIResponse(body)
	case ProtocolAnthropic:
		return decodeAnthropicResponse(body)
	case ProtocolGemini:
		return decodeGeminiResponse(body)
	case ProtocolCustomHTTP:
		return decodeCustomResponse(body, instance.config.Custom.Response)
	default:
		return Completion{}, fmt.Errorf("unsupported LLM protocol %q", instance.config.Protocol)
	}
}

func (instance *client) applyHeaders(
	ctx context.Context,
	headers http.Header,
	redactor secrets.Redactor,
) error {
	for name, value := range instance.config.Headers {
		headers.Set(name, value)
	}
	if instance.config.APIKeyRef.Scheme != "" {
		value, err := instance.resolver.Resolve(ctx, instance.config.APIKeyRef)
		if err != nil {
			return fmt.Errorf("resolve LLM API key: %w", err)
		}
		redactor.AddSecret(value)
		switch instance.config.Protocol {
		case ProtocolOpenAICompatible:
			headers.Set("Authorization", "Bearer "+string(value))
		case ProtocolAnthropic:
			headers.Set("X-Api-Key", string(value))
		case ProtocolGemini:
			headers.Set("X-Goog-Api-Key", string(value))
		}
		secrets.Wipe(value)
	}
	for name, reference := range instance.config.SecretHeaders {
		value, err := instance.resolver.Resolve(ctx, reference)
		if err != nil {
			return fmt.Errorf("resolve LLM secret header %q: %w", name, err)
		}
		redactor.AddSecret(value)
		headers.Set(name, string(value))
		secrets.Wipe(value)
	}
	return nil
}

func endpointURL(baseURL, relativePath string) (string, error) {
	parsed, err := url.Parse(baseURL)
	if err != nil {
		return "", fmt.Errorf("parse LLM base URL: %w", err)
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/") + "/" + strings.TrimLeft(relativePath, "/")
	return parsed.String(), nil
}

func readBounded(reader io.Reader, limit int64) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read LLM response: %w", err)
	}
	if int64(len(body)) > limit {
		return nil, ErrResponseTooLarge
	}
	return body, nil
}
