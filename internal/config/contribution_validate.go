package config

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
)

func ValidateContributionValues(contributions []Contribution, values map[string]any) error {
	for _, contribution := range contributions {
		if contribution.SourceID == "" || contribution.Schema == nil {
			return fmt.Errorf("configuration contribution requires a source ID and schema")
		}
		if err := rejectExternalSchemaReferences(contribution.Schema, contribution.Prefix); err != nil {
			return err
		}
		digest := sha256.Sum256([]byte(
			"keypool.config-contribution-schema/v1\x00" + contribution.SourceID + "\x00" + contribution.Prefix,
		))
		location := "https://schemas.keypool-orchestrator.invalid/config/" +
			hex.EncodeToString(digest[:]) + ".json"
		compiler := jsonschema.NewCompiler()
		compiler.AssertFormat()
		if err := compiler.AddResource(location, contribution.Schema); err != nil {
			return fmt.Errorf("add configuration schema for %q: %w", contribution.SourceID, err)
		}
		schema, err := compiler.Compile(location)
		if err != nil {
			return fmt.Errorf("compile configuration schema for %q: %w", contribution.SourceID, err)
		}
		var document any = values
		if contribution.Prefix != "" {
			configured, exists := Lookup(values, contribution.Prefix)
			if !exists {
				configured = map[string]any{}
			}
			document = configured
		}
		if err := schema.Validate(document); err != nil {
			field := contribution.Prefix
			if field == "" {
				field = contribution.SourceID
			}
			return fmt.Errorf("validate configuration at %s: %w", field, err)
		}
	}
	return nil
}

func rejectExternalSchemaReferences(value any, location string) error {
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			if key == "$ref" {
				reference, ok := child.(string)
				if !ok || !strings.HasPrefix(reference, "#") {
					return fmt.Errorf("configuration schema at %s contains an external $ref", location)
				}
			}
			if err := rejectExternalSchemaReferences(child, location); err != nil {
				return err
			}
		}
	case []any:
		for _, child := range typed {
			if err := rejectExternalSchemaReferences(child, location); err != nil {
				return err
			}
		}
	}
	return nil
}
