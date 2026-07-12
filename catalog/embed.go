package catalog

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"path"
)

//go:embed connectors/*.json sites/*.json
var files embed.FS

func Connector(name string) (map[string]any, error) {
	return document(path.Join("connectors", name+".json"))
}

func Site(name string) (map[string]any, error) {
	return document(path.Join("sites", name+".json"))
}

func document(name string) (map[string]any, error) {
	encoded, err := files.ReadFile(name)
	if err != nil {
		return nil, fmt.Errorf("read embedded catalog document %q: %w", name, err)
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var result map[string]any
	if err := decoder.Decode(&result); err != nil {
		return nil, fmt.Errorf("decode embedded catalog document %q: %w", name, err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("embedded catalog document %q contains trailing JSON", name)
	}
	return result, nil
}
