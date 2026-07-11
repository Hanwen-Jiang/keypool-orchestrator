package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func TestClientEnforcesTimeoutAndBodyLimits(t *testing.T) {
	request := CompletionRequest{
		Messages: []Message{{Role: "user", Content: "fixture request"}},
	}
	t.Run("timeout", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
			time.Sleep(100 * time.Millisecond)
		}))
		t.Cleanup(server.Close)
		client := mustTestClient(t, Config{
			Protocol: ProtocolOpenAICompatible,
			BaseURL:  server.URL + "/v1",
			Model:    "fixture-model",
			Timeout:  20 * time.Millisecond,
		})
		_, err := client.Complete(context.Background(), request)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("LLM timeout error=%v want context deadline", err)
		}
	})

	t.Run("request body", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			t.Fatal("oversized request reached server")
		}))
		t.Cleanup(server.Close)
		client := mustTestClient(t, Config{
			Protocol:        ProtocolOpenAICompatible,
			BaseURL:         server.URL + "/v1",
			Model:           "fixture-model",
			MaxRequestBytes: 64,
		})
		oversized := request
		oversized.Messages[0].Content = strings.Repeat("r", 256)
		_, err := client.Complete(context.Background(), oversized)
		if !errors.Is(err, ErrRequestTooLarge) {
			t.Fatalf("oversized LLM request error=%v", err)
		}
	})

	t.Run("response body", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(writer, strings.Repeat("s", 256))
		}))
		t.Cleanup(server.Close)
		client := mustTestClient(t, Config{
			Protocol:         ProtocolOpenAICompatible,
			BaseURL:          server.URL + "/v1",
			Model:            "fixture-model",
			MaxResponseBytes: 64,
		})
		_, err := client.Complete(context.Background(), request)
		if !errors.Is(err, ErrResponseTooLarge) {
			t.Fatalf("oversized LLM response error=%v", err)
		}
	})
}

func TestClientRedactsSecretsFromProtocolErrorsAndCompletions(t *testing.T) {
	resolvedValue := strings.Join([]string{"fixture", "provider", "sensitive", "value"}, "-")
	t.Setenv("KEYPOOL_LLM_REDACTION_VALUE", resolvedValue)
	reference, err := secrets.ParseReference("env://KEYPOOL_LLM_REDACTION_VALUE")
	if err != nil {
		t.Fatalf("parse redaction reference: %v", err)
	}
	request := CompletionRequest{Messages: []Message{{Role: "user", Content: "fixture request"}}}

	t.Run("protocol error", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			writer.WriteHeader(http.StatusUnauthorized)
			_, _ = fmt.Fprintf(writer, `{"error":"provider reflected %s"}`, resolvedValue)
		}))
		t.Cleanup(server.Close)
		client := mustTestClient(t, Config{
			Protocol:  ProtocolOpenAICompatible,
			BaseURL:   server.URL + "/v1",
			Model:     "fixture-model",
			APIKeyRef: reference,
		})
		_, err := client.Complete(context.Background(), request)
		if !errors.Is(err, ErrProtocol) || strings.Contains(err.Error(), resolvedValue) ||
			!strings.Contains(err.Error(), secrets.RedactedMarker) {
			t.Fatalf("redacted protocol error=%v", err)
		}
	})

	t.Run("completion", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			writer.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(writer, `{"model":"fixture","choices":[{"message":{"content":"echo %s"},"finish_reason":"stop"}]}`, resolvedValue)
		}))
		t.Cleanup(server.Close)
		client := mustTestClient(t, Config{
			Protocol:  ProtocolOpenAICompatible,
			BaseURL:   server.URL + "/v1",
			Model:     "fixture-model",
			APIKeyRef: reference,
		})
		completion, err := client.Complete(context.Background(), request)
		if err != nil {
			t.Fatalf("complete redaction fixture: %v", err)
		}
		if strings.Contains(completion.Text, resolvedValue) || !strings.Contains(completion.Text, secrets.RedactedMarker) {
			t.Fatalf("redacted completion=%#v", completion)
		}
	})
}

func TestClientDoesNotFollowRedirectsWithSecretHeaders(t *testing.T) {
	resolvedValue := strings.Join([]string{"fixture", "redirect", "header", "value"}, "-")
	t.Setenv("KEYPOOL_LLM_REDIRECT_VALUE", resolvedValue)
	reference, err := secrets.ParseReference("env://KEYPOOL_LLM_REDIRECT_VALUE")
	if err != nil {
		t.Fatalf("parse redirect reference: %v", err)
	}
	var destinationCalls atomic.Int64
	destination := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		destinationCalls.Add(1)
		_, _ = io.WriteString(writer, `{"model":"fixture","choices":[{"message":{"content":"must-not-run"},"finish_reason":"stop"}]}`)
	}))
	t.Cleanup(destination.Close)
	source := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		http.Redirect(writer, request, destination.URL+"/capture", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(source.Close)
	client := mustTestClient(t, Config{
		Protocol: ProtocolOpenAICompatible,
		BaseURL:  source.URL + "/v1",
		Model:    "fixture-model",
		SecretHeaders: map[string]secrets.Reference{
			"X-Workspace-Key": reference,
		},
	})
	_, err = client.Complete(context.Background(), CompletionRequest{
		Messages: []Message{{Role: "user", Content: "fixture request"}},
	})
	if !errors.Is(err, ErrProtocol) || destinationCalls.Load() != 0 {
		t.Fatalf("redirect error=%v destination calls=%d", err, destinationCalls.Load())
	}
}

func TestClientRejectsLiteralSensitiveHeaders(t *testing.T) {
	headerName := "Authorization"
	headerValue := strings.Repeat("v", 24)
	_, err := NewClient(Config{
		Protocol: ProtocolOpenAICompatible,
		BaseURL:  "https://llm.invalid/v1",
		Model:    "fixture-model",
		Headers:  map[string]string{headerName: headerValue},
	}, ClientOptions{})
	if err == nil || strings.Contains(err.Error(), headerValue) {
		t.Fatalf("literal sensitive header error=%v", err)
	}
}

func TestClientSnapshotsMutableConfiguration(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/v1/generate" || request.Header.Get("X-Fixture-Mode") != "original" {
			t.Errorf("snapshotted request path=%q headers=%#v", request.URL.Path, request.Header)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		var body map[string]any
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			t.Errorf("decode snapshotted request: %v", err)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		payload := body["payload"].(map[string]any)
		if payload["fixed"] != "original" || payload["model"] != "fixture-model" {
			t.Errorf("snapshotted request body=%#v", body)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		writer.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(writer, `{"result":{"text":"fixture-completion"}}`)
	}))
	t.Cleanup(server.Close)

	config := Config{
		Protocol: ProtocolCustomHTTP, BaseURL: server.URL + "/v1", Model: "fixture-model",
		Headers: map[string]string{"X-Fixture-Mode": "original"},
		Custom: &CustomProtocol{
			Method: "POST", Path: "generate",
			RequestTemplate: map[string]any{
				"payload": map[string]any{"fixed": "original"},
			},
			Bindings: map[string]string{"/payload/model": "model"},
			Response: CustomResponseMapping{TextPointer: "/result/text"},
		},
	}
	client := mustTestClient(t, config)
	config.Headers["X-Fixture-Mode"] = "mutated"
	config.Custom.Path = "mutated"
	config.Custom.RequestTemplate["payload"].(map[string]any)["fixed"] = "mutated"
	config.Custom.Bindings["/payload/model"] = "system"
	config.Custom.Response.TextPointer = "/mutated"

	completion, err := client.Complete(context.Background(), CompletionRequest{
		Messages: []Message{{Role: "user", Content: "fixture"}},
	})
	if err != nil {
		t.Fatalf("complete with snapshotted configuration: %v", err)
	}
	if completion.Text != "fixture-completion" {
		t.Fatalf("snapshotted completion=%#v", completion)
	}
}

func TestClientRejectsCanonicalHeaderConflicts(t *testing.T) {
	t.Setenv("KEYPOOL_LLM_CONFLICT_VALUE", "fixture-conflict-value")
	reference, err := secrets.ParseReference("env://KEYPOOL_LLM_CONFLICT_VALUE")
	if err != nil {
		t.Fatalf("parse header conflict reference: %v", err)
	}
	tests := []struct {
		name   string
		config Config
	}{
		{
			name: "public and secret differ only by case",
			config: Config{
				Headers:       map[string]string{"X-Fixture-Mode": "public-value"},
				SecretHeaders: map[string]secrets.Reference{"x-fixture-mode": reference},
			},
		},
		{
			name: "duplicate public headers differ only by case",
			config: Config{
				Headers: map[string]string{
					"X-Fixture-Mode": "first-value",
					"x-fixture-mode": "second-value",
				},
			},
		},
		{
			name: "provider API reference and explicit header conflict",
			config: Config{
				APIKeyRef: reference,
				SecretHeaders: map[string]secrets.Reference{
					strings.ToLower("Authorization"): reference,
				},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.config.Protocol = ProtocolOpenAICompatible
			test.config.BaseURL = "https://llm.invalid/v1"
			test.config.Model = "fixture-model"
			if _, err := NewClient(test.config, ClientOptions{
				Resolver: secrets.NewResolver(secrets.ResolverOptions{}),
			}); err == nil || !strings.Contains(err.Error(), "header") {
				t.Fatalf("canonical header conflict error=%v", err)
			}
		})
	}
}

func mustTestClient(t *testing.T, config Config) Client {
	t.Helper()
	client, err := NewClient(config, ClientOptions{Resolver: secrets.NewResolver(secrets.ResolverOptions{})})
	if err != nil {
		t.Fatalf("create test LLM client: %v", err)
	}
	return client
}
