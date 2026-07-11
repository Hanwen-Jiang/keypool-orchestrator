package llm

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
)

func buildGeminiRequest(config Config, request CompletionRequest) wireRequest {
	contents := make([]any, 0, len(request.Messages))
	for _, message := range request.Messages {
		role := message.Role
		if role == "assistant" {
			role = "model"
		}
		contents = append(contents, map[string]any{
			"role": role, "parts": []any{map[string]any{"text": message.Content}},
		})
	}
	body := map[string]any{"contents": contents}
	if request.System != "" {
		body["systemInstruction"] = map[string]any{
			"parts": []any{map[string]any{"text": request.System}},
		}
	}
	if request.MaxOutputTokens > 0 || request.ResponseSchema != nil {
		generation := map[string]any{}
		if request.MaxOutputTokens > 0 {
			generation["maxOutputTokens"] = request.MaxOutputTokens
		}
		if request.ResponseSchema != nil {
			generation["responseMimeType"] = "application/json"
			generation["responseSchema"] = request.ResponseSchema
		}
		body["generationConfig"] = generation
	}
	path := "models/" + url.PathEscape(config.Model) + ":generateContent"
	return wireRequest{method: http.MethodPost, path: path, body: body}
}

func decodeGeminiResponse(body []byte) (Completion, error) {
	var response struct {
		ModelVersion string `json:"modelVersion"`
		Candidates   []struct {
			Content struct {
				Parts []struct {
					Text string `json:"text"`
				} `json:"parts"`
			} `json:"content"`
			FinishReason string `json:"finishReason"`
		} `json:"candidates"`
		Usage struct {
			Input  int `json:"promptTokenCount"`
			Output int `json:"candidatesTokenCount"`
		} `json:"usageMetadata"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return Completion{}, fmt.Errorf("decode Gemini response: %w", err)
	}
	if len(response.Candidates) != 1 || len(response.Candidates[0].Content.Parts) == 0 {
		return Completion{}, fmt.Errorf("Gemini response requires exactly one candidate with content")
	}
	text := ""
	for _, part := range response.Candidates[0].Content.Parts {
		text += part.Text
	}
	if text == "" {
		return Completion{}, fmt.Errorf("Gemini response content is empty")
	}
	return Completion{
		Text: text, Model: response.ModelVersion,
		FinishReason: response.Candidates[0].FinishReason,
		Usage:        Usage{InputTokens: response.Usage.Input, OutputTokens: response.Usage.Output},
	}, nil
}
