package importer

import (
	"encoding/csv"
	"fmt"
	"io"
	"strings"
)

func readCSV(reader io.Reader) ([]map[string]any, error) {
	parser := csv.NewReader(io.LimitReader(reader, maxLegacyFileBytes+1))
	rawHeaders, err := parser.Read()
	if err != nil {
		return nil, fmt.Errorf("read legacy CSV header: %w", err)
	}
	headers := append([]string(nil), rawHeaders...)
	parser.ReuseRecord = true
	for index, header := range headers {
		headers[index] = strings.TrimSpace(strings.ToLower(header))
		if headers[index] == "" {
			return nil, fmt.Errorf("legacy CSV header contains an empty field")
		}
	}
	records := make([]map[string]any, 0)
	for rowNumber := 2; ; rowNumber++ {
		row, err := parser.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read legacy CSV row %d: %w", rowNumber, err)
		}
		record := make(map[string]any, len(headers))
		for index, header := range headers {
			value := strings.TrimSpace(row[index])
			if header == "models" || header == "available_models" || header == "upstream_models" {
				record[header] = splitList(value)
			} else {
				record[header] = value
			}
		}
		records = append(records, record)
	}
	return records, nil
}

func splitList(value string) []any {
	if value == "" {
		return []any{}
	}
	fields := strings.FieldsFunc(value, func(character rune) bool {
		return character == ';' || character == '|' || character == ','
	})
	result := make([]any, 0, len(fields))
	for _, field := range fields {
		if trimmed := strings.TrimSpace(field); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}
