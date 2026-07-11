package diagnostics

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

type BuilderOptions struct {
	Now      func() time.Time
	Redactor secrets.Redactor
}

type Builder struct {
	now      func() time.Time
	redactor secrets.Redactor
}

type ArtifactMetadata struct {
	Path      string
	Kind      string
	SHA256    string
	SizeBytes int64
	Sensitive bool
}

type Input struct {
	SchemaVersions    map[string]string
	JobID             string
	AttemptID         string
	ProfileRevisionID string
	JobState          string
	Manifest          contracts.WorkerManifest
	Config            map[string]any
	Events            []contracts.JobEvent
	Artifacts         []ArtifactMetadata
}

type Bundle struct {
	GeneratedAt    string             `json:"generatedAt"`
	SchemaVersions map[string]string  `json:"schemaVersions"`
	Job            JobMetadata        `json:"job"`
	Worker         WorkerMetadata     `json:"worker"`
	ConfigFields   []string           `json:"configFields"`
	Events         []EventMetadata    `json:"events"`
	Artifacts      []ArtifactEvidence `json:"artifacts"`
	ContentSHA256  string             `json:"contentSha256"`
}

type JobMetadata struct {
	ID                string `json:"id"`
	AttemptID         string `json:"attemptId"`
	ProfileRevisionID string `json:"profileRevisionId,omitempty"`
	State             string `json:"state,omitempty"`
}

type WorkerMetadata struct {
	ID               string               `json:"id,omitempty"`
	Version          string               `json:"version,omitempty"`
	ProtocolVersions []string             `json:"protocolVersions"`
	Capabilities     []CapabilityMetadata `json:"capabilities"`
}

type CapabilityMetadata struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type EventMetadata struct {
	Sequence  int64  `json:"sequence"`
	Stage     string `json:"stage"`
	Timestamp string `json:"timestamp"`
	Severity  string `json:"severity"`
	Category  string `json:"category,omitempty"`
}

type ArtifactEvidence struct {
	Kind       string `json:"kind"`
	SHA256     string `json:"sha256"`
	PathSHA256 string `json:"pathSha256"`
	SizeBytes  int64  `json:"sizeBytes"`
}

func NewBuilder(options BuilderOptions) *Builder {
	now := options.Now
	if now == nil {
		now = time.Now
	}
	redactor := options.Redactor
	if redactor == nil {
		redactor = secrets.NewRedactor()
	}
	return &Builder{now: now, redactor: redactor}
}

func (builder *Builder) Build(destination string, input Input) (Bundle, error) {
	if input.JobID == "" || input.AttemptID == "" {
		return Bundle{}, fmt.Errorf("diagnostic job and attempt IDs are required")
	}
	artifacts := make([]ArtifactEvidence, 0, len(input.Artifacts))
	for _, artifact := range input.Artifacts {
		if !validSHA256(artifact.SHA256) || artifact.Kind == "" || artifact.Path == "" || artifact.SizeBytes < 0 {
			return Bundle{}, fmt.Errorf("diagnostic artifact metadata is invalid")
		}
		if artifact.Sensitive {
			continue
		}
		pathHash := sha256.Sum256([]byte(artifact.Path))
		artifacts = append(artifacts, ArtifactEvidence{
			Kind:       builder.redactor.RedactString(artifact.Kind),
			SHA256:     artifact.SHA256,
			PathSHA256: hex.EncodeToString(pathHash[:]),
			SizeBytes:  artifact.SizeBytes,
		})
	}
	sort.Slice(artifacts, func(left, right int) bool {
		if artifacts[left].Kind != artifacts[right].Kind {
			return artifacts[left].Kind < artifacts[right].Kind
		}
		return artifacts[left].SHA256 < artifacts[right].SHA256
	})

	capabilities := make([]CapabilityMetadata, 0, len(input.Manifest.Capabilities))
	for _, capability := range input.Manifest.Capabilities {
		capabilities = append(capabilities, CapabilityMetadata{
			Name:    builder.redactor.RedactString(capability.Name),
			Version: builder.redactor.RedactString(capability.Version),
		})
	}
	sort.Slice(capabilities, func(left, right int) bool {
		if capabilities[left].Name != capabilities[right].Name {
			return capabilities[left].Name < capabilities[right].Name
		}
		return capabilities[left].Version < capabilities[right].Version
	})

	events := make([]EventMetadata, 0, len(input.Events))
	for _, event := range input.Events {
		events = append(events, EventMetadata{
			Sequence:  event.Sequence,
			Stage:     builder.redactor.RedactString(event.Stage),
			Timestamp: event.Timestamp.UTC().Format(time.RFC3339Nano),
			Severity:  event.Severity,
			Category:  event.Category,
		})
	}
	sort.Slice(events, func(left, right int) bool { return events[left].Sequence < events[right].Sequence })

	protocolVersions := append([]string(nil), input.Manifest.ProtocolVersions...)
	sort.Strings(protocolVersions)
	bundle := Bundle{
		GeneratedAt:    builder.now().UTC().Format(time.RFC3339Nano),
		SchemaVersions: copyStringMap(input.SchemaVersions, builder.redactor),
		Job: JobMetadata{
			ID:                builder.redactor.RedactString(input.JobID),
			AttemptID:         builder.redactor.RedactString(input.AttemptID),
			ProfileRevisionID: builder.redactor.RedactString(input.ProfileRevisionID),
			State:             builder.redactor.RedactString(input.JobState),
		},
		Worker: WorkerMetadata{
			ID:               builder.redactor.RedactString(input.Manifest.WorkerID),
			Version:          builder.redactor.RedactString(input.Manifest.WorkerVersion),
			ProtocolVersions: protocolVersions,
			Capabilities:     capabilities,
		},
		ConfigFields: collectConfigFields(input.Config),
		Events:       events,
		Artifacts:    artifacts,
	}
	hashInput, err := json.Marshal(bundle)
	if err != nil {
		return Bundle{}, fmt.Errorf("encode diagnostic bundle hash input: %w", err)
	}
	hash := sha256.Sum256(hashInput)
	bundle.ContentSHA256 = hex.EncodeToString(hash[:])
	encoded, err := json.MarshalIndent(bundle, "", "  ")
	if err != nil {
		return Bundle{}, fmt.Errorf("encode diagnostic bundle: %w", err)
	}
	encoded = append(encoded, '\n')
	if err := writeRestrictedFile(destination, encoded); err != nil {
		return Bundle{}, err
	}
	return bundle, nil
}

func collectConfigFields(config map[string]any) []string {
	fields := make([]string, 0)
	var walk func(string, any)
	walk = func(prefix string, value any) {
		switch typed := value.(type) {
		case map[string]any:
			keys := make([]string, 0, len(typed))
			for key := range typed {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				path := key
				if prefix != "" {
					path = prefix + "." + key
				}
				if unsafeConfigField(key) {
					continue
				}
				walk(path, typed[key])
			}
		default:
			if prefix != "" {
				fields = append(fields, prefix)
			}
		}
	}
	walk("", config)
	sort.Strings(fields)
	return fields
}

func unsafeConfigField(field string) bool {
	normalized := strings.Map(func(character rune) rune {
		if unicode.IsLetter(character) || unicode.IsDigit(character) {
			return unicode.ToLower(character)
		}
		return -1
	}, field)
	for _, forbidden := range []string{
		"cookie",
		"mailboxcontent",
		"messagebody",
		"raw",
		"requestbody",
		"responsebody",
		"session",
	} {
		if strings.Contains(normalized, forbidden) {
			return true
		}
	}
	return false
}

func copyStringMap(values map[string]string, redactor secrets.Redactor) map[string]string {
	result := make(map[string]string, len(values))
	for key, value := range values {
		result[redactor.RedactString(key)] = redactor.RedactString(value)
	}
	return result
}

func writeRestrictedFile(destination string, content []byte) error {
	absolute, err := filepath.Abs(destination)
	if err != nil {
		return fmt.Errorf("resolve diagnostic destination: %w", err)
	}
	if info, err := os.Lstat(absolute); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return fmt.Errorf("diagnostic destination must be a regular non-symlink file")
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("inspect diagnostic destination: %w", err)
	}
	directory := filepath.Dir(absolute)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return fmt.Errorf("create diagnostic directory: %w", err)
	}
	file, err := os.CreateTemp(directory, ".keypool-diagnostic-*")
	if err != nil {
		return fmt.Errorf("create diagnostic temporary file: %w", err)
	}
	tempPath := file.Name()
	cleanup := func() {
		_ = file.Close()
		_ = os.Remove(tempPath)
	}
	if err := file.Chmod(0o600); err != nil {
		cleanup()
		return fmt.Errorf("restrict diagnostic temporary file: %w", err)
	}
	if _, err := file.Write(content); err != nil {
		cleanup()
		return fmt.Errorf("write diagnostic bundle: %w", err)
	}
	if err := file.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("sync diagnostic bundle: %w", err)
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("close diagnostic bundle: %w", err)
	}
	if err := os.Rename(tempPath, absolute); err != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("install diagnostic bundle: %w", err)
	}
	if err := os.Chmod(absolute, 0o600); err != nil {
		return fmt.Errorf("restrict diagnostic bundle: %w", err)
	}
	return nil
}

func validSHA256(value string) bool {
	return len(value) == 64 && strings.Trim(value, "0123456789abcdef") == ""
}
