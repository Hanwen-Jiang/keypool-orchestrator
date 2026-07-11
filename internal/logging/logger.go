package logging

import (
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

type Level string

const (
	LevelDebug Level = "debug"
	LevelInfo  Level = "info"
	LevelWarn  Level = "warn"
	LevelError Level = "error"
)

func (level Level) valid() bool {
	return level == LevelDebug || level == LevelInfo || level == LevelWarn || level == LevelError
}

type Options struct {
	Now      func() time.Time
	Redactor secrets.Redactor
}

type Logger struct {
	writer   io.Writer
	now      func() time.Time
	redactor secrets.Redactor
	mutex    sync.Mutex
}

type record struct {
	Timestamp string         `json:"timestamp"`
	Level     Level          `json:"level"`
	Message   string         `json:"message"`
	Fields    map[string]any `json:"fields,omitempty"`
}

func New(writer io.Writer, options Options) *Logger {
	if writer == nil {
		writer = io.Discard
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	redactor := options.Redactor
	if redactor == nil {
		redactor = secrets.NewRedactor()
	}
	return &Logger{writer: writer, now: now, redactor: redactor}
}

func (logger *Logger) Log(level Level, message string, fields map[string]any) error {
	if !level.valid() {
		return fmt.Errorf("unsupported log level %q", level)
	}
	redactedFields, err := cloneAndRedact(fields, logger.redactor)
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(record{
		Timestamp: logger.now().UTC().Format(time.RFC3339Nano),
		Level:     level,
		Message:   logger.redactor.RedactString(message),
		Fields:    redactedFields,
	})
	if err != nil {
		return fmt.Errorf("encode structured log: %w", err)
	}
	encoded = append(encoded, '\n')
	logger.mutex.Lock()
	defer logger.mutex.Unlock()
	if _, err := logger.writer.Write(encoded); err != nil {
		return fmt.Errorf("write structured log: %w", err)
	}
	return nil
}

func cloneAndRedact(fields map[string]any, redactor secrets.Redactor) (map[string]any, error) {
	if fields == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("encode structured log fields: %w", err)
	}
	var cloned map[string]any
	if err := json.Unmarshal(encoded, &cloned); err != nil {
		return nil, fmt.Errorf("clone structured log fields: %w", err)
	}
	return redactValue(cloned, redactor).(map[string]any), nil
}

func redactValue(value any, redactor secrets.Redactor) any {
	switch typed := value.(type) {
	case string:
		return redactor.RedactString(typed)
	case []any:
		for index, item := range typed {
			typed[index] = redactValue(item, redactor)
		}
		return typed
	case map[string]any:
		for key, item := range typed {
			typed[key] = redactValue(item, redactor)
		}
		return typed
	default:
		return value
	}
}
