package profiles

import (
	"context"
	"fmt"
	"strings"
	"unicode"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

type Validator interface {
	Validate(context.Context, map[string]any) error
}

type ValidatorFunc func(context.Context, map[string]any) error

func (function ValidatorFunc) Validate(ctx context.Context, config map[string]any) error {
	if function == nil {
		return nil
	}
	return function(ctx, config)
}

func validateConfig(config map[string]any) error {
	if config == nil {
		return fmt.Errorf("profile config must be a JSON object")
	}
	return validateConfigValue(config, "config")
}

func ValidatePersistentConfig(config map[string]any) error {
	return validateConfig(config)
}

func validateConfigValue(value any, path string) error {
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			childPath := path + "." + key
			if isSecretReferenceMapField(key) {
				references, ok := child.(map[string]any)
				if !ok {
					return fmt.Errorf("%s must contain a secret-reference object or be omitted", childPath)
				}
				for name, rawReference := range references {
					referenceValue, ok := rawReference.(string)
					if !ok || referenceValue == "" {
						return fmt.Errorf("%s.%s must contain a secret reference or be omitted", childPath, name)
					}
					if _, err := secrets.ParseReference(referenceValue); err != nil {
						return fmt.Errorf("%s.%s must contain a supported secret reference", childPath, name)
					}
				}
				continue
			}
			if isSecretReferenceField(key) || isSecretValueField(key) {
				referenceValue, ok := child.(string)
				if !ok || referenceValue == "" {
					return fmt.Errorf("%s must contain a secret reference or be omitted", childPath)
				}
				if _, err := secrets.ParseReference(referenceValue); err != nil {
					return fmt.Errorf("%s must contain a supported secret reference", childPath)
				}
				continue
			}
			if err := validateConfigValue(child, childPath); err != nil {
				return err
			}
		}
	case []any:
		for index, child := range typed {
			if err := validateConfigValue(child, fmt.Sprintf("%s[%d]", path, index)); err != nil {
				return err
			}
		}
	}
	return nil
}

func isSecretReferenceMapField(name string) bool {
	normalized := normalizeFieldName(name)
	for _, suffix := range []string{
		"secretrefs",
		"tokenrefs",
		"passwordrefs",
		"apikeyrefs",
		"adminkeyrefs",
		"authorizationrefs",
	} {
		if strings.HasSuffix(normalized, suffix) {
			return true
		}
	}
	return false
}

func isSecretReferenceField(name string) bool {
	normalized := normalizeFieldName(name)
	return strings.HasSuffix(normalized, "secretref") ||
		strings.HasSuffix(normalized, "tokenref") ||
		strings.HasSuffix(normalized, "passwordref") ||
		normalized == "apikeyref" ||
		normalized == "adminkeyref" ||
		normalized == "authorizationref"
}

func isSecretValueField(name string) bool {
	normalized := normalizeFieldName(name)
	for _, suffix := range []string{"secret", "token", "password", "passwd", "apikey", "adminkey", "authorization"} {
		if strings.HasSuffix(normalized, suffix) {
			return true
		}
	}
	return false
}

func normalizeFieldName(value string) string {
	return strings.Map(func(character rune) rune {
		if unicode.IsLetter(character) || unicode.IsDigit(character) {
			return unicode.ToLower(character)
		}
		return -1
	}, value)
}
