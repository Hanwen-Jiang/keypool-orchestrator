package config

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

type DisplayValue struct {
	Set       bool     `json:"set"`
	Value     any      `json:"value,omitempty"`
	SecretRef string   `json:"secretRef,omitempty"`
	Options   []Option `json:"options,omitempty"`
}

type Change struct {
	Path                 string       `json:"path"`
	Before               DisplayValue `json:"before"`
	After                DisplayValue `json:"after"`
	OptionSource         string       `json:"optionSource,omitempty"`
	OptionRevisionSHA256 string       `json:"optionRevisionSha256,omitempty"`
	OptionFetchedAt      *time.Time   `json:"optionFetchedAt,omitempty"`
}

func BuildDiff(
	before map[string]any,
	after map[string]any,
	questions []Question,
	snapshots map[string]OptionSnapshot,
) ([]Change, error) {
	sorted := append([]Question(nil), questions...)
	sort.Slice(sorted, func(left, right int) bool { return sorted[left].ID < sorted[right].ID })
	changes := make([]Change, 0)
	seen := make(map[string]struct{}, len(sorted))
	for _, question := range sorted {
		if _, duplicate := seen[question.ID]; duplicate {
			return nil, fmt.Errorf("duplicate diff question ID %q", question.ID)
		}
		seen[question.ID] = struct{}{}
		beforeValue, beforeSet := Lookup(before, question.ID)
		afterValue, afterSet := Lookup(after, question.ID)
		if beforeSet == afterSet && reflect.DeepEqual(beforeValue, afterValue) {
			continue
		}
		change := Change{Path: question.ID, OptionSource: question.OptionSource}
		var snapshot *OptionSnapshot
		if question.OptionSource != "" {
			configured, ok := snapshots[question.OptionSource]
			if !ok {
				return nil, fmt.Errorf("question %q requires option snapshot %q", question.ID, question.OptionSource)
			}
			if err := validateOptionSnapshot(configured, question.OptionSource); err != nil {
				return nil, err
			}
			snapshot = &configured
			change.OptionRevisionSHA256 = configured.RevisionSHA256
			fetchedAt := configured.FetchedAt
			change.OptionFetchedAt = &fetchedAt
		}
		var err error
		change.Before, err = displayValue(question, beforeValue, beforeSet, snapshot)
		if err != nil {
			return nil, fmt.Errorf("display %s before value: %w", question.ID, err)
		}
		change.After, err = displayValue(question, afterValue, afterSet, snapshot)
		if err != nil {
			return nil, fmt.Errorf("display %s after value: %w", question.ID, err)
		}
		changes = append(changes, change)
	}
	return changes, nil
}

func RedactSecretReference(raw string) (string, error) {
	reference, err := secrets.ParseReference(raw)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256([]byte("keypool.secret-reference-display/v1\x00" + raw))
	return reference.Scheme + "://#" + hex.EncodeToString(digest[:])[:12], nil
}

func displayValue(question Question, value any, set bool, snapshot *OptionSnapshot) (DisplayValue, error) {
	display := DisplayValue{Set: set}
	if !set {
		return display, nil
	}
	if question.Secret {
		reference, ok := value.(string)
		if !ok {
			return DisplayValue{}, fmt.Errorf("secret value must be a reference string")
		}
		redacted, err := RedactSecretReference(reference)
		if err != nil {
			return DisplayValue{}, err
		}
		display.SecretRef = redacted
		return display, nil
	}
	if snapshot != nil {
		ids, err := optionIDs(value)
		if err != nil {
			return DisplayValue{}, err
		}
		byID := make(map[string]string, len(snapshot.Options))
		for _, option := range snapshot.Options {
			byID[option.ID] = option.Name
		}
		for _, id := range ids {
			name := byID[id]
			if name == "" {
				name = "(unavailable)"
			}
			display.Options = append(display.Options, Option{ID: id, Name: name})
		}
		return display, nil
	}
	display.Value = cloneValue(value)
	return display, nil
}

func optionIDs(value any) ([]string, error) {
	switch typed := value.(type) {
	case string:
		return []string{typed}, nil
	case []string:
		return append([]string(nil), typed...), nil
	case []any:
		result := make([]string, 0, len(typed))
		for _, item := range typed {
			id, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("remote option IDs must be strings")
			}
			result = append(result, id)
		}
		return result, nil
	default:
		return nil, fmt.Errorf("remote option value must be a string or string array")
	}
}

func validateOptionSnapshot(snapshot OptionSnapshot, source string) error {
	if snapshot.Source != source || snapshot.FetchedAt.IsZero() {
		return fmt.Errorf("option snapshot %q has mismatched source or fetch time", source)
	}
	if len(snapshot.RevisionSHA256) != 64 || strings.Trim(snapshot.RevisionSHA256, "0123456789abcdef") != "" {
		return fmt.Errorf("option snapshot %q has invalid revision SHA-256", source)
	}
	seen := make(map[string]struct{}, len(snapshot.Options))
	for _, option := range snapshot.Options {
		if option.ID == "" || option.Name == "" {
			return fmt.Errorf("option snapshot %q contains an empty option", source)
		}
		if _, duplicate := seen[option.ID]; duplicate {
			return fmt.Errorf("option snapshot %q contains duplicate ID %q", source, option.ID)
		}
		seen[option.ID] = struct{}{}
	}
	return nil
}

func ValidateOptionSnapshot(snapshot OptionSnapshot, source string) error {
	return validateOptionSnapshot(snapshot, source)
}

func ValidateOptionSelection(
	values map[string]any,
	question Question,
	snapshot OptionSnapshot,
) error {
	if question.ID == "" || question.OptionSource == "" {
		return fmt.Errorf("remote option question requires an ID and option source")
	}
	if err := validateOptionSnapshot(snapshot, question.OptionSource); err != nil {
		return err
	}
	selected, exists := Lookup(values, question.ID)
	if !exists {
		return nil
	}
	ids, err := optionIDs(selected)
	if err != nil {
		return err
	}
	available := make(map[string]struct{}, len(snapshot.Options))
	for _, option := range snapshot.Options {
		available[option.ID] = struct{}{}
	}
	for _, id := range ids {
		if _, ok := available[id]; !ok {
			return fmt.Errorf("%w for question %q", ErrOptionUnavailable, question.ID)
		}
	}
	return nil
}
