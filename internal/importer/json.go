package importer

import (
	"encoding/json"
	"fmt"
	"io"
)

func readJSON(reader io.Reader) ([]map[string]any, error) {
	decoder := json.NewDecoder(io.LimitReader(reader, maxLegacyFileBytes+1))
	var document any
	if err := decoder.Decode(&document); err != nil {
		return nil, fmt.Errorf("decode legacy JSON: %w", err)
	}
	return recordsFromJSON(document)
}

func recordsFromJSON(document any) ([]map[string]any, error) {
	switch typed := document.(type) {
	case []any:
		return objectRecords(typed)
	case map[string]any:
		for _, name := range []string{"accounts", "records", "items", "data"} {
			if wrapped, ok := typed[name].([]any); ok {
				return objectRecords(wrapped)
			}
		}
		return []map[string]any{typed}, nil
	default:
		return nil, fmt.Errorf("legacy JSON root must be an object or array")
	}
}

func objectRecords(values []any) ([]map[string]any, error) {
	records := make([]map[string]any, 0, len(values))
	for index, value := range values {
		record, ok := value.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("legacy JSON record %d must be an object", index)
		}
		records = append(records, record)
	}
	return records, nil
}
