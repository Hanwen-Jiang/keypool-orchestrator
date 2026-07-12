package managedai

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	catalogdata "github.com/keypool-orchestrator/keypool-orchestrator/catalog"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/llm"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func TestProfileClientResolverUsesExactRevisionAndDefersSecrets(t *testing.T) {
	const apiSecret = "managed-api-secret-fixture"
	const headerSecret = "managed-header-secret-fixture"
	var selectedCalls atomic.Int32
	selectedServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		selectedCalls.Add(1)
		if request.URL.Path != "/v1/chat/completions" || request.Header.Get("Authorization") != "Bearer "+apiSecret ||
			request.Header.Get("X-Managed-Secret") != headerSecret || request.Header.Get("X-Managed-Public") != "fixture-public" {
			t.Errorf("selected LLM request path=%q headers=%v", request.URL.Path, request.Header)
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(writer, `{"model":"selected-model","choices":[{"message":{"content":"selected-completion"},"finish_reason":"stop"}]}`)
	}))
	defer selectedServer.Close()
	var defaultCalls atomic.Int32
	defaultServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		defaultCalls.Add(1)
		http.Error(writer, "wrong default profile", http.StatusInternalServerError)
	}))
	defer defaultServer.Close()

	databaseHandle := openManagedResolverDatabase(t)
	installManagedLLMConnector(t, databaseHandle, mustManagedLLMManifest(t), "llm-embedded", "llm", "1.0.0")
	selectedRevision := createManagedProfileRevision(t, databaseHandle, "selected-managed-profile", map[string]any{
		"connectors": map[string]any{"llm": "llm-embedded"},
		"llm": map[string]any{
			"protocol": "openai-compatible", "base_url": selectedServer.URL + "/v1",
			"model": "selected-model", "headers": map[string]any{"X-Managed-Public": "fixture-public"},
			"secret_headers": map[string]any{"X-Managed-Secret": "env://MANAGED_HEADER"},
			"api_key_ref":    "env://MANAGED_API_KEY", "timeout_ms": 5000,
		},
	})
	defaultRevision := createManagedProfileRevision(t, databaseHandle, "default-managed-profile", map[string]any{
		"connectors": map[string]any{"llm": "llm-embedded"},
		"llm": map[string]any{
			"protocol": "openai-compatible", "base_url": defaultServer.URL + "/v1",
			"model": "wrong-default-model",
		},
	})
	profileService := profiles.NewService(profiles.NewRepository(databaseHandle), profiles.ServiceOptions{})
	if _, err := profileService.SetDefault(
		context.Background(), defaultRevision.ProfileName, defaultRevision.ID,
	); err != nil {
		t.Fatalf("set unrelated default managed profile: %v", err)
	}

	secretResolver := &recordingManagedSecretResolver{values: map[string]string{
		"env://MANAGED_API_KEY": apiSecret,
		"env://MANAGED_HEADER":  headerSecret,
	}}
	resolver, err := NewProfileClientResolver(databaseHandle, ProfileClientResolverOptions{
		SecretResolver: secretResolver,
	})
	if err != nil {
		t.Fatalf("create profile LLM resolver: %v", err)
	}
	if len(secretResolver.calls) != 0 {
		t.Fatalf("resolver construction resolved secrets: %#v", secretResolver.calls)
	}
	client, err := resolver.Resolve(context.Background(), selectedRevision.ID)
	if err != nil {
		t.Fatalf("resolve selected profile LLM: %v", err)
	}
	if len(secretResolver.calls) != 0 {
		t.Fatalf("client construction resolved secrets: %#v", secretResolver.calls)
	}
	completion, err := client.Complete(context.Background(), llm.CompletionRequest{
		Messages: []llm.Message{{Role: "user", Content: "fixture request"}},
	})
	if err != nil || completion.Text != "selected-completion" {
		t.Fatalf("selected profile completion=%#v error=%v", completion, err)
	}
	sort.Strings(secretResolver.calls)
	if !reflect.DeepEqual(secretResolver.calls, []string{
		"env://MANAGED_API_KEY", "env://MANAGED_HEADER",
	}) || selectedCalls.Load() != 1 || defaultCalls.Load() != 0 {
		t.Fatalf(
			"resolved references=%#v selected calls=%d default calls=%d",
			secretResolver.calls, selectedCalls.Load(), defaultCalls.Load(),
		)
	}
}

func TestProfileClientResolverMapsAllSupportedProtocols(t *testing.T) {
	responses := map[string]string{
		"/v1/chat/completions":                     `{"model":"openai-model","choices":[{"message":{"content":"openai-compatible-result"},"finish_reason":"stop"}]}`,
		"/v1/messages":                             `{"model":"anthropic-model","content":[{"type":"text","text":"anthropic-result"}],"stop_reason":"end_turn"}`,
		"/v1/models/model-fixture:generateContent": `{"modelVersion":"gemini-model","candidates":[{"content":{"parts":[{"text":"gemini-result"}]},"finishReason":"STOP"}]}`,
		"/v1/generate":                             `{"result":{"text":"custom-http-result","model":"custom-model","finish":"done"},"i":3,"o":4}`,
	}
	var mutex sync.Mutex
	requested := make(map[string]int)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, err := io.ReadAll(request.Body)
		if err != nil {
			t.Errorf("read protocol request: %v", err)
		}
		if request.Method != http.MethodPost ||
			(!strings.Contains(string(body), "model-fixture") && !strings.Contains(request.URL.Path, "model-fixture")) {
			t.Errorf("protocol request method=%s path=%s body=%s", request.Method, request.URL.Path, body)
		}
		response, exists := responses[request.URL.Path]
		if !exists {
			http.NotFound(writer, request)
			return
		}
		mutex.Lock()
		requested[request.URL.Path]++
		mutex.Unlock()
		writer.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(writer, response)
	}))
	defer server.Close()

	databaseHandle := openManagedResolverDatabase(t)
	installManagedLLMConnector(t, databaseHandle, mustManagedLLMManifest(t), "llm-embedded", "llm", "1.0.0")
	resolver, err := NewProfileClientResolver(databaseHandle, ProfileClientResolverOptions{
		SecretResolver: &recordingManagedSecretResolver{},
	})
	if err != nil {
		t.Fatalf("create protocol profile resolver: %v", err)
	}
	tests := []struct {
		protocol string
		path     string
	}{
		{protocol: "openai-compatible", path: "/v1/chat/completions"},
		{protocol: "anthropic", path: "/v1/messages"},
		{protocol: "gemini", path: "/v1/models/model-fixture:generateContent"},
		{protocol: "custom-http", path: "/v1/generate"},
	}
	for _, test := range tests {
		t.Run(test.protocol, func(t *testing.T) {
			llmConfig := map[string]any{
				"protocol": test.protocol, "base_url": server.URL + "/v1",
				"model": "model-fixture", "timeout_ms": 5000,
				"max_request_bytes": 65536, "max_response_bytes": 65536,
			}
			if test.protocol == "custom-http" {
				llmConfig["custom_protocol"] = map[string]any{
					"method": "POST", "path": "generate",
					"request_template": map[string]any{"payload": map[string]any{}},
					"bindings": map[string]any{
						"/payload/model": "model", "/payload/messages": "messages",
						"/payload/response_schema": "response_schema",
					},
					"response": map[string]any{
						"text_pointer": "/result/text", "model_pointer": "/result/model",
						"finish_reason_pointer": "/result/finish",
						"input_tokens_pointer":  "/i", "output_tokens_pointer": "/o",
					},
				}
			}
			revision := createManagedProfileRevision(
				t, databaseHandle, "managed-protocol-"+test.protocol,
				map[string]any{
					"connectors": map[string]any{"llm": "llm-embedded"},
					"llm":        llmConfig,
				},
			)
			client, err := resolver.Resolve(context.Background(), revision.ID)
			if err != nil {
				t.Fatalf("resolve %s client: %v", test.protocol, err)
			}
			completion, err := client.Complete(context.Background(), llm.CompletionRequest{
				System:          "fixture system",
				Messages:        []llm.Message{{Role: "user", Content: "fixture message"}},
				MaxOutputTokens: 256,
				ResponseSchema:  map[string]any{"type": "object"},
			})
			if err != nil || completion.Text != test.protocol+"-result" {
				t.Fatalf("%s completion=%#v error=%v", test.protocol, completion, err)
			}
			mutex.Lock()
			calls := requested[test.path]
			mutex.Unlock()
			if calls != 1 {
				t.Fatalf("%s endpoint calls=%d", test.protocol, calls)
			}
		})
	}
}

func TestProfileClientResolverRejectsRevisionAndManifestMismatchWithoutSecrets(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(map[string]any, map[string]any, *string, *string, *string, *string)
	}{
		{
			name: "selected connector missing",
			mutate: func(_ map[string]any, _ map[string]any, selectedID, _, _, _ *string) {
				*selectedID = "llm-missing"
			},
		},
		{
			name: "stored kind mismatch",
			mutate: func(_ map[string]any, _ map[string]any, _, rowKind, _, _ *string) {
				*rowKind = "custom"
			},
		},
		{
			name: "stored version mismatch",
			mutate: func(_ map[string]any, _ map[string]any, _, _, rowVersion, _ *string) {
				*rowVersion = "2.0.0"
			},
		},
		{
			name: "manifest identity mismatch",
			mutate: func(manifest map[string]any, _ map[string]any, _, _, _, _ *string) {
				manifest["connectorId"] = "llm-other"
			},
		},
		{
			name: "missing completion capability",
			mutate: func(manifest map[string]any, _ map[string]any, _, _, _, _ *string) {
				manifest["capabilities"] = []any{"llm.health"}
			},
		},
		{
			name: "malformed manifest schema",
			mutate: func(manifest map[string]any, _ map[string]any, _, _, _, _ *string) {
				manifest["configSchema"] = "not-an-object"
			},
		},
		{
			name: "unknown profile field",
			mutate: func(_ map[string]any, config map[string]any, _, _, _, _ *string) {
				config["injected_field"] = true
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			databaseHandle := openManagedResolverDatabase(t)
			manifest := mustManagedLLMManifest(t)
			llmConfig := map[string]any{
				"protocol": "openai-compatible", "base_url": "https://llm.invalid/v1",
				"model": "fixture-model", "api_key_ref": "env://MANAGED_FAIL_CLOSED",
			}
			selectedID, rowID, rowKind, rowVersion := "llm-embedded", "llm-embedded", "llm", "1.0.0"
			test.mutate(manifest, llmConfig, &selectedID, &rowKind, &rowVersion, &rowID)
			installManagedLLMConnector(t, databaseHandle, manifest, rowID, rowKind, rowVersion)
			revision := createManagedProfileRevision(t, databaseHandle, "managed-invalid-profile", map[string]any{
				"connectors": map[string]any{"llm": selectedID}, "llm": llmConfig,
			})
			secretResolver := &recordingManagedSecretResolver{values: map[string]string{
				"env://MANAGED_FAIL_CLOSED": "must-not-resolve",
			}}
			resolver, err := NewProfileClientResolver(databaseHandle, ProfileClientResolverOptions{
				SecretResolver: secretResolver,
			})
			if err != nil {
				t.Fatalf("create fail-closed profile resolver: %v", err)
			}
			if _, err := resolver.Resolve(context.Background(), revision.ID); err == nil || len(secretResolver.calls) != 0 {
				t.Fatalf("mismatched profile error=%v secret calls=%#v", err, secretResolver.calls)
			}
		})
	}
}

type recordingManagedSecretResolver struct {
	values map[string]string
	calls  []string
}

func (resolver *recordingManagedSecretResolver) Resolve(
	_ context.Context,
	reference secrets.Reference,
) ([]byte, error) {
	key := reference.String()
	resolver.calls = append(resolver.calls, key)
	value, exists := resolver.values[key]
	if !exists {
		return nil, fmt.Errorf("fixture secret reference %s is unavailable", key)
	}
	return []byte(value), nil
}

func openManagedResolverDatabase(t *testing.T) *sql.DB {
	t.Helper()
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(t.TempDir(), "managed-resolver.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open managed resolver database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	return databaseHandle
}

func mustManagedLLMManifest(t *testing.T) map[string]any {
	t.Helper()
	manifest, err := catalogdata.Connector("llm")
	if err != nil {
		t.Fatalf("load managed LLM manifest: %v", err)
	}
	return manifest
}

func installManagedLLMConnector(
	t *testing.T,
	databaseHandle *sql.DB,
	manifest map[string]any,
	rowID string,
	rowKind string,
	rowVersion string,
) {
	t.Helper()
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("encode managed LLM manifest: %v", err)
	}
	now := time.Date(2026, 7, 12, 2, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	if _, err := databaseHandle.ExecContext(context.Background(), `
		INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		rowID, rowKind, rowVersion, string(encoded), now, now,
	); err != nil {
		t.Fatalf("install managed LLM connector: %v", err)
	}
}

func createManagedProfileRevision(
	t *testing.T,
	databaseHandle *sql.DB,
	name string,
	config map[string]any,
) profiles.Revision {
	t.Helper()
	service := profiles.NewService(profiles.NewRepository(databaseHandle), profiles.ServiceOptions{
		Now: func() time.Time { return time.Date(2026, 7, 12, 2, 5, 0, 0, time.UTC) },
	})
	revision, err := service.CreateRevision(context.Background(), name, "v1", config)
	if err != nil {
		t.Fatalf("create managed profile revision %q: %v", name, err)
	}
	return revision
}
