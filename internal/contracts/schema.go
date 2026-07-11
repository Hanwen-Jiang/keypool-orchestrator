package contracts

import (
	"encoding/json"
	"fmt"

	contractsfs "github.com/keypool-orchestrator/keypool-orchestrator/contracts/schemas"
	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
)

var v1SchemaNames = map[string]struct{}{
	"worker-manifest":     {},
	"job-request":         {},
	"job-event":           {},
	"job-result":          {},
	"connector-manifest":  {},
	"site-manifest":       {},
	"upstream-credential": {},
	"sink-delivery":       {},
}

func LoadV1(name string) (*jsonschema.Schema, error) {
	if _, ok := v1SchemaNames[name]; !ok {
		return nil, fmt.Errorf("unknown v1 schema %q", name)
	}

	path := "v1/" + name + ".schema.json"
	data, err := contractsfs.Files.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read embedded schema %q: %w", name, err)
	}

	var document any
	if err := json.Unmarshal(data, &document); err != nil {
		return nil, fmt.Errorf("decode embedded schema %q: %w", name, err)
	}

	location := "https://schemas.keypool-orchestrator.invalid/v1/" + name + ".schema.json"
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	if err := compiler.AddResource(location, document); err != nil {
		return nil, fmt.Errorf("add embedded schema %q: %w", name, err)
	}
	schema, err := compiler.Compile(location)
	if err != nil {
		return nil, fmt.Errorf("compile embedded schema %q: %w", name, err)
	}
	return schema, nil
}

func ValidateV1(name string, document any) error {
	schema, err := LoadV1(name)
	if err != nil {
		return err
	}
	if err := schema.Validate(document); err != nil {
		return fmt.Errorf("validate %s v1 document: %w", name, err)
	}
	return nil
}
