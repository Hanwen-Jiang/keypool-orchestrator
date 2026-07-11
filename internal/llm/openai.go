package llm

import (
	"encoding/json"
	"fmt"
	"net/http"
)

func buildOpenAIRequest(config Config, request CompletionRequest) wireRequest {
	messages := make([]any, 0, len(request.Messages)+1)
	if request.System != "" {
		messages = append(messages, map[string]any{"role": "system", "content": request.System})
	}
	for _, message := range request.Messages {
		messages = append(messages, map[string]any{"role": message.Role, "content": message.Content})
	}
	body := map[string]any{"model": config.Model, "messages": messages}
	if request.MaxOutputTokens > 0 {
		body["max_tokens"] = request.MaxOutputTokens
	}
	if request.ResponseSchema != nil {
		body["response_format"] = map[string]any{
			"type": "json_schema",
			"json_schema": map[string]any{
				"name":   "proposal",
				"strict": true,
				"schema": request.ResponseSchema,
			},
		}
	}
	return wireRequest{method: http.MethodPost, path: "chat/completions", body: body}
}

func decodeOpenAIResponse(body []byte) (Completion, error) {
	var response struct {
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			Input  int `json:"prompt_tokens"`
			Output int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return Completion{}, fmt.Errorf("decode OpenAI response: %w", err)
	}
	if len(response.Choices) != 1 || response.Choices[0].Message.Content == "" {
		return Completion{}, fmt.Errorf("OpenAI response requires exactly one non-empty choice")
	}
	return Completion{
		Text:         response.Choices[0].Message.Content,
		Model:        response.Model,
		FinishReason: response.Choices[0].FinishReason,
		Usage:        Usage{InputTokens: response.Usage.Input, OutputTokens: response.Usage.Output},
	}, nil
}
