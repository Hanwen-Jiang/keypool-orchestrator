package workers

import (
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

const RedactedMarker = secrets.RedactedMarker

type Redactor struct {
	delegate secrets.Redactor
}

func NewRedactor(values map[string]string) Redactor {
	redactor := Redactor{delegate: secrets.NewRedactor()}
	for _, secret := range values {
		redactor.AddSecret([]byte(secret))
	}
	return redactor
}

func (r Redactor) AddSecret(value []byte) {
	if r.delegate != nil {
		r.delegate.AddSecret(value)
	}
}

func (r Redactor) String(value string) string {
	if r.delegate == nil {
		return value
	}
	return r.delegate.RedactString(value)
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
