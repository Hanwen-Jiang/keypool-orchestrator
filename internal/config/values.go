package config

import (
	"fmt"
	"reflect"
	"strings"
)

func ApplyAnswer(input map[string]any, question Question, answer any) (map[string]any, error) {
	if err := validateQuestionPath(question.ID, false); err != nil {
		return nil, err
	}
	values, err := CloneValues(input)
	if err != nil {
		return nil, err
	}
	if emptyAnswer(answer) {
		if question.Required {
			return nil, fmt.Errorf("question %q requires a value", question.ID)
		}
		unsetPath(values, strings.Split(question.ID, "."))
		return values, nil
	}
	setPath(values, strings.Split(question.ID, "."), cloneValue(answer))
	return values, nil
}

func Lookup(values map[string]any, path string) (any, bool) {
	if validateQuestionPath(path, false) != nil {
		return nil, false
	}
	var current any = values
	for _, segment := range strings.Split(path, ".") {
		object, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		current, ok = object[segment]
		if !ok {
			return nil, false
		}
	}
	return current, true
}

func CloneValues(values map[string]any) (map[string]any, error) {
	if values == nil {
		return nil, fmt.Errorf("configuration values must be an object")
	}
	cloned, ok := cloneValue(values).(map[string]any)
	if !ok {
		return nil, fmt.Errorf("configuration values must be an object")
	}
	return cloned, nil
}

func cloneValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		result := make(map[string]any, len(typed))
		for key, child := range typed {
			result[key] = cloneValue(child)
		}
		return result
	case []any:
		result := make([]any, len(typed))
		for index, child := range typed {
			result[index] = cloneValue(child)
		}
		return result
	case []string:
		return append([]string(nil), typed...)
	case []int:
		return append([]int(nil), typed...)
	default:
		return typed
	}
}

func emptyAnswer(value any) bool {
	if value == nil {
		return true
	}
	switch typed := value.(type) {
	case string:
		return typed == ""
	case []any:
		return len(typed) == 0
	case []string:
		return len(typed) == 0
	}
	reflected := reflect.ValueOf(value)
	return reflected.IsValid() &&
		(reflected.Kind() == reflect.Slice || reflected.Kind() == reflect.Map) &&
		reflected.Len() == 0
}

func setPath(values map[string]any, segments []string, answer any) {
	current := values
	for _, segment := range segments[:len(segments)-1] {
		next, ok := current[segment].(map[string]any)
		if !ok {
			next = make(map[string]any)
			current[segment] = next
		}
		current = next
	}
	current[segments[len(segments)-1]] = answer
}

func unsetPath(values map[string]any, segments []string) bool {
	segment := segments[0]
	if len(segments) == 1 {
		delete(values, segment)
		return len(values) == 0
	}
	next, ok := values[segment].(map[string]any)
	if !ok {
		return len(values) == 0
	}
	if unsetPath(next, segments[1:]) {
		delete(values, segment)
	}
	return len(values) == 0
}
