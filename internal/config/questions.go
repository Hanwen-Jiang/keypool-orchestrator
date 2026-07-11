package config

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

var questionSegmentPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]*$`)

func GenerateQuestions(contributions []Contribution) ([]Question, error) {
	byID := make(map[string]Question)
	for _, contribution := range contributions {
		if contribution.SourceID == "" || contribution.Schema == nil {
			return nil, fmt.Errorf("question contribution requires a source ID and schema")
		}
		if err := validateQuestionPath(contribution.Prefix, true); err != nil {
			return nil, fmt.Errorf("contribution %q prefix: %w", contribution.SourceID, err)
		}
		if schemaType(contribution.Schema) != "object" {
			return nil, fmt.Errorf("contribution %q root schema must have type object", contribution.SourceID)
		}
		if err := collectQuestions(byID, contribution, contribution.Prefix, contribution.Schema, true); err != nil {
			return nil, err
		}
		for secretPath := range contribution.SecretPaths {
			id := joinQuestionPath(contribution.Prefix, secretPath)
			question, ok := byID[id]
			if !ok || !question.Secret {
				return nil, fmt.Errorf("contribution %q secret field %q did not produce a secret question", contribution.SourceID, secretPath)
			}
		}
	}
	questions := make([]Question, 0, len(byID))
	for _, question := range byID {
		questions = append(questions, question)
	}
	sort.Slice(questions, func(left, right int) bool {
		return questions[left].ID < questions[right].ID
	})
	return questions, nil
}

func collectQuestions(
	byID map[string]Question,
	contribution Contribution,
	prefix string,
	schema map[string]any,
	ancestorsRequired bool,
) error {
	properties, ok := schema["properties"].(map[string]any)
	if !ok {
		return fmt.Errorf("schema at %q must declare object properties", pathLabel(prefix))
	}
	required := stringSet(schema["required"])
	propertyNames := make([]string, 0, len(properties))
	for name := range properties {
		propertyNames = append(propertyNames, name)
	}
	sort.Strings(propertyNames)
	for _, name := range propertyNames {
		if !questionSegmentPattern.MatchString(name) {
			return fmt.Errorf("schema property %q is not a stable question path segment", name)
		}
		property, ok := properties[name].(map[string]any)
		if !ok {
			return fmt.Errorf("schema property %q must be an object", joinQuestionPath(prefix, name))
		}
		id := joinQuestionPath(prefix, name)
		fieldRequired := ancestorsRequired && required[name]
		if schemaType(property) == "object" {
			if _, hasChildren := property["properties"]; hasChildren {
				if err := collectQuestions(byID, contribution, id, property, fieldRequired); err != nil {
					return err
				}
				continue
			}
		}
		question, err := questionFromSchema(contribution, id, property, fieldRequired)
		if err != nil {
			return err
		}
		if _, duplicate := byID[id]; duplicate {
			return fmt.Errorf("duplicate generated question ID %q", id)
		}
		byID[id] = question
	}
	return nil
}

func questionFromSchema(
	contribution Contribution,
	id string,
	schema map[string]any,
	required bool,
) (Question, error) {
	metadata, _ := schema["x-keypool-ui"].(map[string]any)
	label, _ := metadata["label"].(string)
	if label == "" {
		label = humanizeQuestionID(id)
	}
	help, _ := metadata["help"].(string)
	if help == "" {
		help = "Configure " + label + "."
	}
	question := Question{
		ID:           id,
		SourceID:     contribution.SourceID,
		Type:         schemaType(schema),
		Label:        label,
		Help:         help,
		Required:     required,
		Secret:       boolMetadata(metadata, "secret") || contributionSecretQuestion(contribution, id),
		UnsetAllowed: boolMetadata(metadata, "unsetAllowed"),
	}
	if question.Type == "" {
		question.Type = "string"
	}
	if question.Required && question.UnsetAllowed {
		return Question{}, fmt.Errorf("required question %q cannot allow unset", id)
	}
	optionSource, _ := metadata["optionSource"].(string)
	question.OptionSource = strings.ReplaceAll(optionSource, "{prefix}", contribution.Prefix)
	if strings.Contains(question.OptionSource, "{prefix}") || strings.HasPrefix(question.OptionSource, ".") {
		return Question{}, fmt.Errorf("question %q has invalid option source %q", id, question.OptionSource)
	}
	if question.Type == "array" {
		question.Multiple = true
		items, _ := schema["items"].(map[string]any)
		question.Options = enumOptions(items, metadata)
	} else {
		question.Options = enumOptions(schema, metadata)
	}
	return question, nil
}

func contributionSecretQuestion(contribution Contribution, id string) bool {
	relative := id
	if contribution.Prefix != "" {
		relative = strings.TrimPrefix(id, contribution.Prefix+".")
	}
	_, secret := contribution.SecretPaths[relative]
	return secret
}

func enumOptions(schema, metadata map[string]any) []Option {
	values, _ := schema["enum"].([]any)
	if len(values) == 0 {
		return nil
	}
	names, _ := metadata["optionNames"].(map[string]any)
	options := make([]Option, 0, len(values))
	for _, value := range values {
		id, ok := value.(string)
		if !ok {
			continue
		}
		name := id
		if configured, ok := names[id].(string); ok && configured != "" {
			name = configured
		}
		options = append(options, Option{ID: id, Name: name})
	}
	return options
}

func schemaType(schema map[string]any) string {
	value, _ := schema["type"].(string)
	return value
}

func stringSet(value any) map[string]bool {
	result := make(map[string]bool)
	values, _ := value.([]any)
	for _, item := range values {
		if text, ok := item.(string); ok {
			result[text] = true
		}
	}
	return result
}

func boolMetadata(metadata map[string]any, field string) bool {
	value, _ := metadata[field].(bool)
	return value
}

func joinQuestionPath(prefix, segment string) string {
	if prefix == "" {
		return segment
	}
	return prefix + "." + segment
}

func validateQuestionPath(path string, allowEmpty bool) error {
	if path == "" && allowEmpty {
		return nil
	}
	if path == "" {
		return fmt.Errorf("question path is empty")
	}
	for _, segment := range strings.Split(path, ".") {
		if !questionSegmentPattern.MatchString(segment) {
			return fmt.Errorf("question path %q contains invalid segment %q", path, segment)
		}
	}
	return nil
}

func pathLabel(path string) string {
	if path == "" {
		return "<root>"
	}
	return path
}

func humanizeQuestionID(id string) string {
	segments := strings.Split(id, ".")
	leaf := strings.ReplaceAll(segments[len(segments)-1], "_", " ")
	if leaf == "" {
		return id
	}
	return strings.ToUpper(leaf[:1]) + leaf[1:]
}
