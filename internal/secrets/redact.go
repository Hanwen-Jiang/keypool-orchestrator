package secrets

import (
	"sort"
	"strings"
	"sync"
)

const RedactedMarker = "[REDACTED]"

type Redactor interface {
	AddSecret([]byte)
	RedactString(string) string
}

type redactor struct {
	mutex    sync.RWMutex
	secrets  map[string]struct{}
	replacer *strings.Replacer
}

func NewRedactor() Redactor {
	return &redactor{secrets: make(map[string]struct{})}
}

func (instance *redactor) AddSecret(secret []byte) {
	if len(secret) == 0 {
		return
	}
	value := string(append([]byte(nil), secret...))
	instance.mutex.Lock()
	defer instance.mutex.Unlock()
	if _, exists := instance.secrets[value]; exists {
		return
	}
	instance.secrets[value] = struct{}{}
	values := make([]string, 0, len(instance.secrets))
	for item := range instance.secrets {
		values = append(values, item)
	}
	sort.Slice(values, func(left, right int) bool {
		if len(values[left]) == len(values[right]) {
			return values[left] < values[right]
		}
		return len(values[left]) > len(values[right])
	})
	pairs := make([]string, 0, len(values)*2)
	for _, item := range values {
		pairs = append(pairs, item, RedactedMarker)
	}
	instance.replacer = strings.NewReplacer(pairs...)
}

func (instance *redactor) RedactString(value string) string {
	instance.mutex.RLock()
	defer instance.mutex.RUnlock()
	if instance.replacer == nil {
		return value
	}
	return instance.replacer.Replace(value)
}

func Wipe(value []byte) {
	for index := range value {
		value[index] = 0
	}
}
