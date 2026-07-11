package llm

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func TestClientsMapProviderRequestsAndResponses(t *testing.T) {
	resolvedHeaderValue := strings.Join([]string{"fixture", "llm", "header", "value"}, "-")
	t.Setenv("KEYPOOL_LLM_API_VALUE", resolvedHeaderValue)
	apiReference, err := secrets.ParseReference("env://KEYPOOL_LLM_API_VALUE")
	if err != nil {
		t.Fatalf("parse LLM API reference: %v", err)
	}
	type capturedRequest struct {
		path    string
		header  http.Header
		body    map[string]any
		rawBody string
	}
	captured := make(chan capturedRequest, 4)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, readErr := io.ReadAll(request.Body)
		if readErr != nil {
			t.Errorf("read LLM fixture request: %v", readErr)
			writer.WriteHeader(http.StatusInternalServerError)
			return
		}
		var document map[string]any
		if err := json.Unmarshal(body, &document); err != nil {
			t.Errorf("decode LLM fixture request: %v", err)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		captured <- capturedRequest{
			path: request.URL.EscapedPath(), header: request.Header.Clone(),
			body: document, rawBody: string(body),
		}
		writer.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(request.URL.Path, "/openai/"):
			_, _ = io.WriteString(writer, `{"model":"openai-fixture","choices":[{"message":{"content":"proposal-openai"},"finish_reason":"stop"}],"usage":{"prompt_tokens":7,"completion_tokens":3}}`)
		case strings.Contains(request.URL.Path, "/anthropic/"):
			_, _ = io.WriteString(writer, `{"model":"anthropic-fixture","content":[{"type":"text","text":"proposal-anthropic"}],"stop_reason":"end_turn","usage":{"input_tokens":8,"output_tokens":4}}`)
		case strings.Contains(request.URL.Path, "/gemini/"):
			_, _ = io.WriteString(writer, `{"modelVersion":"gemini-fixture","candidates":[{"content":{"parts":[{"text":"proposal-gemini"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":9,"candidatesTokenCount":5}}`)
		case strings.Contains(request.URL.Path, "/custom/"):
			_, _ = io.WriteString(writer, `{"result":{"text":"proposal-custom","model":"custom-fixture","finish":"complete"},"usage":{"input":10,"output":6}}`)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)

	tests := []struct {
		name           string
		config         Config
		wantPath       string
		wantText       string
		wantModel      string
		wantFinish     string
		wantInput      int
		wantOutput     int
		wantAuthHeader string
		assertBody     func(*testing.T, map[string]any)
	}{
		{
			name: "openai compatible",
			config: Config{
				Protocol:  ProtocolOpenAICompatible,
				BaseURL:   server.URL + "/openai/v1",
				Model:     "fixture-model",
				APIKeyRef: apiReference,
			},
			wantPath:       "/openai/v1/chat/completions",
			wantText:       "proposal-openai",
			wantModel:      "openai-fixture",
			wantFinish:     "stop",
			wantInput:      7,
			wantOutput:     3,
			wantAuthHeader: "Authorization",
			assertBody: func(t *testing.T, body map[string]any) {
				t.Helper()
				if body["model"] != "fixture-model" || len(body["messages"].([]any)) != 2 {
					t.Fatalf("OpenAI request body=%#v", body)
				}
			},
		},
		{
			name: "anthropic",
			config: Config{
				Protocol:  ProtocolAnthropic,
				BaseURL:   server.URL + "/anthropic/v1",
				Model:     "fixture-model",
				APIKeyRef: apiReference,
			},
			wantPath:       "/anthropic/v1/messages",
			wantText:       "proposal-anthropic",
			wantModel:      "anthropic-fixture",
			wantFinish:     "end_turn",
			wantInput:      8,
			wantOutput:     4,
			wantAuthHeader: "X-Api-Key",
			assertBody: func(t *testing.T, body map[string]any) {
				t.Helper()
				if body["system"] != "fixture system" || len(body["messages"].([]any)) != 1 {
					t.Fatalf("Anthropic request body=%#v", body)
				}
			},
		},
		{
			name: "gemini",
			config: Config{
				Protocol:  ProtocolGemini,
				BaseURL:   server.URL + "/gemini/v1beta",
				Model:     "fixture-model",
				APIKeyRef: apiReference,
			},
			wantPath:       "/gemini/v1beta/models/fixture-model:generateContent",
			wantText:       "proposal-gemini",
			wantModel:      "gemini-fixture",
			wantFinish:     "STOP",
			wantInput:      9,
			wantOutput:     5,
			wantAuthHeader: "X-Goog-Api-Key",
			assertBody: func(t *testing.T, body map[string]any) {
				t.Helper()
				if _, ok := body["systemInstruction"].(map[string]any); !ok || len(body["contents"].([]any)) != 1 {
					t.Fatalf("Gemini request body=%#v", body)
				}
			},
		},
		{
			name: "custom HTTP",
			config: Config{
				Protocol: ProtocolCustomHTTP,
				BaseURL:  server.URL + "/custom/v2",
				Model:    "fixture-model",
				Headers:  map[string]string{"X-Tenant": "fixture-tenant"},
				SecretHeaders: map[string]secrets.Reference{
					"X-Custom-Key": apiReference,
				},
				Custom: &CustomProtocol{
					Method: "POST",
					Path:   "generate",
					RequestTemplate: map[string]any{
						"payload": map[string]any{},
					},
					Bindings: map[string]string{
						"/payload/model":    "model",
						"/payload/system":   "system",
						"/payload/messages": "messages",
					},
					Response: CustomResponseMapping{
						TextPointer:         "/result/text",
						ModelPointer:        "/result/model",
						FinishReasonPointer: "/result/finish",
						InputTokensPointer:  "/usage/" + "input",
						OutputTokensPointer: "/usage/" + "output",
					},
				},
			},
			wantPath:       "/custom/v2/generate",
			wantText:       "proposal-custom",
			wantModel:      "custom-fixture",
			wantFinish:     "complete",
			wantInput:      10,
			wantOutput:     6,
			wantAuthHeader: "X-Custom-Key",
			assertBody: func(t *testing.T, body map[string]any) {
				t.Helper()
				payload := body["payload"].(map[string]any)
				if payload["model"] != "fixture-model" || payload["system"] != "fixture system" || len(payload["messages"].([]any)) != 1 {
					t.Fatalf("custom request body=%#v", body)
				}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.config.Timeout = time.Second
			client, err := NewClient(test.config, ClientOptions{
				Resolver: secrets.NewResolver(secrets.ResolverOptions{}),
			})
			if err != nil {
				t.Fatalf("create %s client: %v", test.name, err)
			}
			completion, err := client.Complete(context.Background(), CompletionRequest{
				System: "fixture system",
				Messages: []Message{{
					Role: "user", Content: "fixture evidence",
				}},
				MaxOutputTokens: 128,
			})
			if err != nil {
				t.Fatalf("complete through %s: %v", test.name, err)
			}
			if completion.Text != test.wantText || completion.Model != test.wantModel ||
				completion.FinishReason != test.wantFinish ||
				completion.Usage.InputTokens != test.wantInput || completion.Usage.OutputTokens != test.wantOutput {
				t.Fatalf("%s completion=%#v", test.name, completion)
			}
			request := <-captured
			if request.path != test.wantPath || request.header.Get("Content-Type") != "application/json" {
				t.Fatalf("%s path=%q headers=%#v", test.name, request.path, request.header)
			}
			wantHeaderValue := resolvedHeaderValue
			if test.wantAuthHeader == "Authorization" {
				wantHeaderValue = "Bearer " + resolvedHeaderValue
			}
			if request.header.Get(test.wantAuthHeader) != wantHeaderValue {
				t.Fatalf("%s auth header=%q", test.name, request.header.Get(test.wantAuthHeader))
			}
			if strings.Contains(request.rawBody, resolvedHeaderValue) {
				t.Fatalf("%s request body contains resolved header value", test.name)
			}
			test.assertBody(t, request.body)
		})
	}
}

func TestClientsMapResponseSchemaToProviderProtocol(t *testing.T) {
	responseSchema := map[string]any{
		"type":     "object",
		"required": []any{"requestId"},
		"properties": map[string]any{
			"requestId": map[string]any{"type": "string"},
		},
	}
	type capture struct {
		body map[string]any
	}
	captured := make(chan capture, 4)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			t.Errorf("decode schema fixture request: %v", err)
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		captured <- capture{body: body}
		writer.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(request.URL.Path, "/openai/"):
			_, _ = io.WriteString(writer, `{"model":"fixture","choices":[{"message":{"content":"{\"requestId\":\"fixture\"}"},"finish_reason":"stop"}]}`)
		case strings.Contains(request.URL.Path, "/anthropic/"):
			_, _ = io.WriteString(writer, `{"model":"fixture","content":[{"type":"tool_use","name":"emit_proposal","input":{"requestId":"fixture"}}],"stop_reason":"tool_use"}`)
		case strings.Contains(request.URL.Path, "/gemini/"):
			_, _ = io.WriteString(writer, `{"modelVersion":"fixture","candidates":[{"content":{"parts":[{"text":"{\"requestId\":\"fixture\"}"}]},"finishReason":"STOP"}]}`)
		case strings.Contains(request.URL.Path, "/custom/"):
			_, _ = io.WriteString(writer, `{"result":{"text":"{\"requestId\":\"fixture\"}"}}`)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)

	tests := []struct {
		name       string
		config     Config
		readSchema func(map[string]any) any
		assert     func(*testing.T, map[string]any)
	}{
		{
			name:   "openai response_format",
			config: Config{Protocol: ProtocolOpenAICompatible, BaseURL: server.URL + "/openai/v1", Model: "fixture"},
			readSchema: func(body map[string]any) any {
				format := body["response_format"].(map[string]any)
				return format["json_schema"].(map[string]any)["schema"]
			},
			assert: func(t *testing.T, body map[string]any) {
				t.Helper()
				format := body["response_format"].(map[string]any)
				definition := format["json_schema"].(map[string]any)
				if format["type"] != "json_schema" || definition["strict"] != true {
					t.Fatalf("OpenAI response format=%#v", format)
				}
			},
		},
		{
			name:   "anthropic tool input_schema",
			config: Config{Protocol: ProtocolAnthropic, BaseURL: server.URL + "/anthropic/v1", Model: "fixture"},
			readSchema: func(body map[string]any) any {
				return body["tools"].([]any)[0].(map[string]any)["input_schema"]
			},
			assert: func(t *testing.T, body map[string]any) {
				t.Helper()
				choice := body["tool_choice"].(map[string]any)
				if choice["type"] != "tool" || choice["name"] != "emit_proposal" {
					t.Fatalf("Anthropic tool choice=%#v", choice)
				}
			},
		},
		{
			name:   "gemini responseSchema",
			config: Config{Protocol: ProtocolGemini, BaseURL: server.URL + "/gemini/v1beta", Model: "fixture"},
			readSchema: func(body map[string]any) any {
				return body["generationConfig"].(map[string]any)["responseSchema"]
			},
			assert: func(t *testing.T, body map[string]any) {
				t.Helper()
				generation := body["generationConfig"].(map[string]any)
				if generation["responseMimeType"] != "application/json" {
					t.Fatalf("Gemini generation config=%#v", generation)
				}
			},
		},
		{
			name: "custom response_schema binding",
			config: Config{
				Protocol: ProtocolCustomHTTP, BaseURL: server.URL + "/custom/v1", Model: "fixture",
				Custom: &CustomProtocol{
					Method: "POST", Path: "generate",
					RequestTemplate: map[string]any{"payload": map[string]any{}},
					Bindings: map[string]string{
						"/payload/messages": "messages",
						"/payload/schema":   "response_schema",
					},
					Response: CustomResponseMapping{TextPointer: "/result/text"},
				},
			},
			readSchema: func(body map[string]any) any {
				return body["payload"].(map[string]any)["schema"]
			},
			assert: func(*testing.T, map[string]any) {},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := mustTestClient(t, test.config)
			completion, err := client.Complete(context.Background(), CompletionRequest{
				Messages:       []Message{{Role: "user", Content: "fixture"}},
				ResponseSchema: responseSchema,
			})
			if err != nil {
				t.Fatalf("complete schema fixture: %v", err)
			}
			if completion.Text != `{"requestId":"fixture"}` {
				t.Fatalf("completion text=%q", completion.Text)
			}
			request := <-captured
			if !reflect.DeepEqual(test.readSchema(request.body), responseSchema) {
				t.Fatalf("mapped response schema=%#v want %#v", test.readSchema(request.body), responseSchema)
			}
			test.assert(t, request.body)
		})
	}
}
