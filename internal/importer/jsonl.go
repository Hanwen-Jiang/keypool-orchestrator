package importer

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

func readJSONL(reader io.Reader) ([]map[string]any, error) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), maxLegacyRecordBytes)
	records := make([]map[string]any, 0)
	line := 0
	for scanner.Scan() {
		line++
		text := strings.TrimSpace(scanner.Text())
		if text == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(text), &record); err != nil {
			return nil, fmt.Errorf("decode legacy JSONL record %d: %w", line, err)
		}
		records = append(records, record)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read legacy JSONL: %w", err)
	}
	return records, nil
}
