package llm

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

type CustomProtocol struct {
	Method          string
	Path            string
	RequestTemplate map[string]any
	Bindings        map[string]string
	Response        CustomResponseMapping
}

type CustomResponseMapping struct {
	TextPointer         string
	ModelPointer        string
	FinishReasonPointer string
	InputTokensPointer  string
	OutputTokensPointer string
}

func validateCustomProtocol(custom *CustomProtocol) error {
	if custom == nil || custom.Path == "" || custom.RequestTemplate == nil ||
		len(custom.Bindings) == 0 || custom.Response.TextPointer == "" {
		return fmt.Errorf("custom HTTP protocol requires path, template, bindings, and response text pointer")
	}
	method := strings.ToUpper(custom.Method)
	if method != http.MethodPost && method != http.MethodPut && method != http.MethodPatch {
		return fmt.Errorf("custom HTTP protocol method must be POST, PUT, or PATCH")
	}
	if strings.HasPrefix(custom.Path, "/") || strings.Contains(custom.Path, "..") {
		return fmt.Errorf("custom HTTP protocol path must be relative and cannot traverse")
	}
	for pointer, source := range custom.Bindings {
		if _, err := parseJSONPointer(pointer); err != nil {
			return fmt.Errorf("custom request binding pointer: %w", err)
		}
		switch source {
		case "model", "system", "messages", "max_output_tokens", "response_schema":
		default:
			return fmt.Errorf("unsupported custom request binding source %q", source)
		}
	}
	for _, pointer := range []string{
		custom.Response.TextPointer,
		custom.Response.ModelPointer,
		custom.Response.FinishReasonPointer,
		custom.Response.InputTokensPointer,
		custom.Response.OutputTokensPointer,
	} {
		if pointer == "" {
			continue
		}
		if _, err := parseJSONPointer(pointer); err != nil {
			return fmt.Errorf("custom response pointer: %w", err)
		}
	}
	return nil
}

func buildCustomRequest(config Config, request CompletionRequest) (wireRequest, error) {
	encoded, err := json.Marshal(config.Custom.RequestTemplate)
	if err != nil {
		return wireRequest{}, fmt.Errorf("encode custom request template: %w", err)
	}
	var body map[string]any
	if err := json.Unmarshal(encoded, &body); err != nil {
		return wireRequest{}, fmt.Errorf("clone custom request template: %w", err)
	}
	messages := make([]any, 0, len(request.Messages))
	for _, message := range request.Messages {
		messages = append(messages, map[string]any{"role": message.Role, "content": message.Content})
	}
	sources := map[string]any{
		"model": config.Model, "system": request.System, "messages": messages,
		"max_output_tokens": request.MaxOutputTokens, "response_schema": request.ResponseSchema,
	}
	for pointer, source := range config.Custom.Bindings {
		if err := setJSONPointer(body, pointer, sources[source]); err != nil {
			return wireRequest{}, fmt.Errorf("apply custom request binding %q: %w", pointer, err)
		}
	}
	return wireRequest{
		method: strings.ToUpper(config.Custom.Method), path: config.Custom.Path, body: body,
	}, nil
}

func decodeCustomResponse(body []byte, mapping CustomResponseMapping) (Completion, error) {
	var document any
	if err := json.Unmarshal(body, &document); err != nil {
		return Completion{}, fmt.Errorf("decode custom response: %w", err)
	}
	text, err := pointerString(document, mapping.TextPointer, true)
	if err != nil {
		return Completion{}, err
	}
	model, err := pointerString(document, mapping.ModelPointer, false)
	if err != nil {
		return Completion{}, err
	}
	finish, err := pointerString(document, mapping.FinishReasonPointer, false)
	if err != nil {
		return Completion{}, err
	}
	input, err := pointerInt(document, mapping.InputTokensPointer)
	if err != nil {
		return Completion{}, err
	}
	output, err := pointerInt(document, mapping.OutputTokensPointer)
	if err != nil {
		return Completion{}, err
	}
	return Completion{
		Text: text, Model: model, FinishReason: finish,
		Usage: Usage{InputTokens: input, OutputTokens: output},
	}, nil
}

func parseJSONPointer(pointer string) ([]string, error) {
	if pointer == "" {
		return nil, nil
	}
	if !strings.HasPrefix(pointer, "/") {
		return nil, fmt.Errorf("JSON pointer must start with slash")
	}
	parts := strings.Split(pointer[1:], "/")
	for index, part := range parts {
		part = strings.ReplaceAll(part, "~1", "/")
		part = strings.ReplaceAll(part, "~0", "~")
		parts[index] = part
	}
	return parts, nil
}

func setJSONPointer(document map[string]any, pointer string, value any) error {
	parts, err := parseJSONPointer(pointer)
	if err != nil || len(parts) == 0 {
		return fmt.Errorf("invalid JSON pointer")
	}
	current := document
	for _, part := range parts[:len(parts)-1] {
		next, ok := current[part].(map[string]any)
		if !ok {
			return fmt.Errorf("JSON pointer parent %q is not an object", part)
		}
		current = next
	}
	current[parts[len(parts)-1]] = value
	return nil
}

func getJSONPointer(document any, pointer string) (any, error) {
	parts, err := parseJSONPointer(pointer)
	if err != nil {
		return nil, err
	}
	current := document
	for _, part := range parts {
		switch typed := current.(type) {
		case map[string]any:
			var exists bool
			current, exists = typed[part]
			if !exists {
				return nil, fmt.Errorf("JSON pointer field %q is missing", part)
			}
		case []any:
			index, err := strconv.Atoi(part)
			if err != nil || index < 0 || index >= len(typed) {
				return nil, fmt.Errorf("JSON pointer array index %q is invalid", part)
			}
			current = typed[index]
		default:
			return nil, fmt.Errorf("JSON pointer traverses a scalar")
		}
	}
	return current, nil
}

func pointerString(document any, pointer string, required bool) (string, error) {
	if pointer == "" {
		if required {
			return "", fmt.Errorf("required custom response pointer is empty")
		}
		return "", nil
	}
	value, err := getJSONPointer(document, pointer)
	if err != nil {
		return "", err
	}
	text, ok := value.(string)
	if !ok || (required && text == "") {
		return "", fmt.Errorf("custom response pointer %q is not a non-empty string", pointer)
	}
	return text, nil
}

func pointerInt(document any, pointer string) (int, error) {
	if pointer == "" {
		return 0, nil
	}
	value, err := getJSONPointer(document, pointer)
	if err != nil {
		return 0, err
	}
	number, ok := value.(float64)
	if !ok || number < 0 || number != float64(int(number)) {
		return 0, fmt.Errorf("custom response pointer %q is not a non-negative integer", pointer)
	}
	return int(number), nil
}
