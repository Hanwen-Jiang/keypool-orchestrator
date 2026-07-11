package workers

import (
	"sort"
	"strings"
)

const RedactedMarker = "[REDACTED]"

type Redactor struct {
	replacer *strings.Replacer
}

func NewRedactor(secrets map[string]string) Redactor {
	unique := make(map[string]struct{}, len(secrets))
	values := make([]string, 0, len(secrets))
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		if _, exists := unique[secret]; exists {
			continue
		}
		unique[secret] = struct{}{}
		values = append(values, secret)
	}
	sort.Slice(values, func(i, j int) bool {
		if len(values[i]) == len(values[j]) {
			return values[i] < values[j]
		}
		return len(values[i]) > len(values[j])
	})
	pairs := make([]string, 0, len(values)*2)
	for _, secret := range values {
		pairs = append(pairs, secret, RedactedMarker)
	}
	if len(pairs) == 0 {
		return Redactor{}
	}
	return Redactor{replacer: strings.NewReplacer(pairs...)}
}

func (r Redactor) String(value string) string {
	if r.replacer == nil {
		return value
	}
	return r.replacer.Replace(value)
}

func (r Redactor) Value(value any) any {
	switch typed := value.(type) {
	case string:
		return r.String(typed)
	case []any:
		result := make([]any, len(typed))
		for index, item := range typed {
			result[index] = r.Value(item)
		}
		return result
	case []string:
		result := make([]string, len(typed))
		for index, item := range typed {
			result[index] = r.String(item)
		}
		return result
	case map[string]any:
		result := make(map[string]any, len(typed))
		for key, item := range typed {
			result[key] = r.Value(item)
		}
		return result
	case map[string]string:
		result := make(map[string]string, len(typed))
		for key, item := range typed {
			result[key] = r.String(item)
		}
		return result
	default:
		return value
	}
}
