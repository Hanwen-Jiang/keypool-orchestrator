package llm

import (
	"encoding/json"
	"fmt"
	"net/http"
)

func buildAnthropicRequest(config Config, request CompletionRequest) wireRequest {
	messages := make([]any, 0, len(request.Messages))
	for _, message := range request.Messages {
		messages = append(messages, map[string]any{"role": message.Role, "content": message.Content})
	}
	maxTokens := request.MaxOutputTokens
	if maxTokens == 0 {
		maxTokens = 1024
	}
	body := map[string]any{
		"model": config.Model, "messages": messages, "max_tokens": maxTokens,
	}
	if request.System != "" {
		body["system"] = request.System
	}
	if request.ResponseSchema != nil {
		body["tools"] = []any{map[string]any{
			"name": "emit_proposal", "description": "Emit the schema-constrained proposal.",
			"input_schema": request.ResponseSchema,
		}}
		body["tool_choice"] = map[string]any{"type": "tool", "name": "emit_proposal"}
	}
	headers := make(http.Header)
	headers.Set("Anthropic-Version", "2023-06-01")
	return wireRequest{method: http.MethodPost, path: "messages", body: body, headers: headers}
}

func decodeAnthropicResponse(body []byte) (Completion, error) {
	var response struct {
		Model   string `json:"model"`
		Content []struct {
			Type  string         `json:"type"`
			Text  string         `json:"text"`
			Input map[string]any `json:"input"`
		} `json:"content"`
		StopReason string `json:"stop_reason"`
		Usage      struct {
			Input  int `json:"input_tokens"`
			Output int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return Completion{}, fmt.Errorf("decode Anthropic response: %w", err)
	}
	text := ""
	for _, block := range response.Content {
		switch {
		case block.Type == "text" && block.Text != "":
			text += block.Text
		case block.Type == "tool_use" && block.Input != nil:
			encoded, err := json.Marshal(block.Input)
			if err != nil {
				return Completion{}, fmt.Errorf("encode Anthropic tool response: %w", err)
			}
			text = string(encoded)
		}
	}
	if text == "" {
		return Completion{}, fmt.Errorf("Anthropic response has no supported content")
	}
	return Completion{
		Text: text, Model: response.Model, FinishReason: response.StopReason,
		Usage: Usage{InputTokens: response.Usage.Input, OutputTokens: response.Usage.Output},
	}, nil
}
