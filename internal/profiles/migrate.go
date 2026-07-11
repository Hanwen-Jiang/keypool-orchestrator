package profiles

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
)

type Migration struct {
	FromVersion string
	ToVersion   string
	Apply       func(map[string]any) (map[string]any, error)
}

type MigrationStep struct {
	FromVersion string
	ToVersion   string
}

type MigrationResult struct {
	SchemaVersion string
	ConfigJSON    string
	ContentSHA256 string
	Steps         []MigrationStep
}

type Migrator struct {
	bySource map[string]Migration
}

func NewMigrator(migrations []Migration) (*Migrator, error) {
	bySource := make(map[string]Migration, len(migrations))
	for _, migration := range migrations {
		if migration.FromVersion == "" || migration.ToVersion == "" || migration.FromVersion == migration.ToVersion {
			return nil, fmt.Errorf("migration versions must be distinct and non-empty")
		}
		if migration.Apply == nil {
			return nil, fmt.Errorf("migration %s to %s has no transform", migration.FromVersion, migration.ToVersion)
		}
		if _, exists := bySource[migration.FromVersion]; exists {
			return nil, fmt.Errorf("multiple migrations start at schema %q", migration.FromVersion)
		}
		bySource[migration.FromVersion] = migration
	}
	for source := range bySource {
		visited := make(map[string]struct{})
		version := source
		for {
			if _, exists := visited[version]; exists {
				return nil, fmt.Errorf("configuration migration cycle starts at %q", source)
			}
			visited[version] = struct{}{}
			migration, exists := bySource[version]
			if !exists {
				break
			}
			version = migration.ToVersion
		}
	}
	return &Migrator{bySource: bySource}, nil
}

func (migrator *Migrator) Migrate(fromVersion, toVersion, configJSON string) (MigrationResult, error) {
	config, canonicalJSON, err := decodeCanonicalConfig(configJSON)
	if err != nil {
		return MigrationResult{}, err
	}
	if fromVersion == "" || toVersion == "" {
		return MigrationResult{}, fmt.Errorf("configuration schema versions are required")
	}
	if fromVersion == toVersion {
		return MigrationResult{
			SchemaVersion: toVersion,
			ConfigJSON:    canonicalJSON,
			ContentSHA256: contentSHA256(toVersion, canonicalJSON),
		}, nil
	}

	currentVersion := fromVersion
	steps := make([]MigrationStep, 0)
	visited := make(map[string]struct{})
	for currentVersion != toVersion {
		if _, exists := visited[currentVersion]; exists {
			return MigrationResult{}, fmt.Errorf("configuration migration cycle encountered at %q", currentVersion)
		}
		visited[currentVersion] = struct{}{}
		migration, exists := migrator.bySource[currentVersion]
		if !exists {
			return MigrationResult{}, fmt.Errorf("no forward configuration migration path from %q to %q", fromVersion, toVersion)
		}
		config, canonicalJSON, err = applyDeterministically(migration, config)
		if err != nil {
			return MigrationResult{}, err
		}
		steps = append(steps, MigrationStep{FromVersion: migration.FromVersion, ToVersion: migration.ToVersion})
		currentVersion = migration.ToVersion
	}
	return MigrationResult{
		SchemaVersion: currentVersion,
		ConfigJSON:    canonicalJSON,
		ContentSHA256: contentSHA256(currentVersion, canonicalJSON),
		Steps:         steps,
	}, nil
}

func applyDeterministically(migration Migration, input map[string]any) (map[string]any, string, error) {
	firstInput, err := cloneConfig(input)
	if err != nil {
		return nil, "", err
	}
	secondInput, err := cloneConfig(input)
	if err != nil {
		return nil, "", err
	}
	firstOutput, err := migration.Apply(firstInput)
	if err != nil {
		return nil, "", fmt.Errorf("migrate configuration %s to %s: %w", migration.FromVersion, migration.ToVersion, err)
	}
	secondOutput, err := migration.Apply(secondInput)
	if err != nil {
		return nil, "", fmt.Errorf("repeat configuration migration %s to %s: %w", migration.FromVersion, migration.ToVersion, err)
	}
	firstJSON, err := canonicalConfig(firstOutput)
	if err != nil {
		return nil, "", fmt.Errorf("canonicalize migration %s output: %w", migration.ToVersion, err)
	}
	secondJSON, err := canonicalConfig(secondOutput)
	if err != nil {
		return nil, "", fmt.Errorf("canonicalize repeated migration %s output: %w", migration.ToVersion, err)
	}
	if firstJSON != secondJSON {
		return nil, "", fmt.Errorf("configuration migration %s to %s is not deterministic", migration.FromVersion, migration.ToVersion)
	}
	result, _, err := decodeCanonicalConfig(firstJSON)
	if err != nil {
		return nil, "", err
	}
	return result, firstJSON, nil
}

func cloneConfig(config map[string]any) (map[string]any, error) {
	canonical, err := canonicalConfig(config)
	if err != nil {
		return nil, err
	}
	cloned, _, err := decodeCanonicalConfig(canonical)
	return cloned, err
}

func canonicalConfig(config map[string]any) (string, error) {
	if config == nil {
		return "", fmt.Errorf("profile config must be a JSON object")
	}
	encoded, err := json.Marshal(config)
	if err != nil {
		return "", fmt.Errorf("encode profile config: %w", err)
	}
	return string(encoded), nil
}

func decodeCanonicalConfig(raw string) (map[string]any, string, error) {
	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.UseNumber()
	var config map[string]any
	if err := decoder.Decode(&config); err != nil {
		return nil, "", fmt.Errorf("decode profile config: %w", err)
	}
	if config == nil {
		return nil, "", fmt.Errorf("profile config must be a JSON object")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, "", fmt.Errorf("profile config contains trailing JSON values")
		}
		return nil, "", fmt.Errorf("decode trailing profile config data: %w", err)
	}
	canonical, err := canonicalConfig(config)
	if err != nil {
		return nil, "", err
	}
	return config, canonical, nil
}

func contentSHA256(schemaVersion, canonicalJSON string) string {
	hash := sha256.Sum256([]byte("keypool.profile/v1\x00" + schemaVersion + "\x00" + canonicalJSON))
	return hex.EncodeToString(hash[:])
}
