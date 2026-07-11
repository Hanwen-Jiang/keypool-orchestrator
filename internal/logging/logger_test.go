package logging

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func TestLoggerWritesStructuredRedactedRecords(t *testing.T) {
	resolvedValue := "fixture-log-sensitive-value"
	redactor := secrets.NewRedactor()
	redactor.AddSecret([]byte(resolvedValue))
	var output bytes.Buffer
	logger := New(&output, Options{
		Now:      func() time.Time { return time.Date(2026, 7, 11, 17, 0, 0, 0, time.UTC) },
		Redactor: redactor,
	})
	err := logger.Log(LevelInfo, "request failed with "+resolvedValue, map[string]any{
		"jobId": "job-fixture",
		"nested": map[string]any{
			"detail": resolvedValue,
		},
		"values": []any{"safe", resolvedValue},
		"level":  "must-not-override",
	})
	if err != nil {
		t.Fatalf("write structured log: %v", err)
	}
	if strings.Contains(output.String(), resolvedValue) {
		t.Fatalf("log leaked resolved value: %s", output.String())
	}
	var record map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(output.Bytes()), &record); err != nil {
		t.Fatalf("decode structured log: %v", err)
	}
	if record["level"] != string(LevelInfo) || record["message"] != "request failed with "+secrets.RedactedMarker {
		t.Fatalf("log record=%#v", record)
	}
	fields := record["fields"].(map[string]any)
	if fields["level"] != "must-not-override" || !strings.Contains(fmt.Sprint(fields), secrets.RedactedMarker) {
		t.Fatalf("redacted fields=%#v", fields)
	}
}

func TestLoggerSerializesConcurrentRecordsAsWholeLines(t *testing.T) {
	var output bytes.Buffer
	logger := New(&output, Options{})
	const writers = 50
	var waitGroup sync.WaitGroup
	for index := 0; index < writers; index++ {
		waitGroup.Add(1)
		go func(index int) {
			defer waitGroup.Done()
			if err := logger.Log(LevelDebug, "fixture concurrent record", map[string]any{"index": index}); err != nil {
				t.Errorf("write concurrent log: %v", err)
			}
		}(index)
	}
	waitGroup.Wait()

	scanner := bufio.NewScanner(bytes.NewReader(output.Bytes()))
	count := 0
	for scanner.Scan() {
		var record map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			t.Fatalf("decode log line %d: %v", count, err)
		}
		count++
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan log lines: %v", err)
	}
	if count != writers {
		t.Fatalf("log line count=%d want %d", count, writers)
	}
}

func TestLoggerRejectsInvalidLevelAndNonJSONFields(t *testing.T) {
	logger := New(&bytes.Buffer{}, Options{})
	if err := logger.Log(Level("verbose"), "fixture", nil); err == nil {
		t.Fatal("invalid log level was accepted")
	}
	if err := logger.Log(LevelInfo, "fixture", map[string]any{"channel": make(chan int)}); err == nil {
		t.Fatal("non-JSON log fields were accepted")
	}
}
