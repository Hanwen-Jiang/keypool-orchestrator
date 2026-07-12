package sinks

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

var localRecordID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)

type LocalOptions struct {
	Directory string
}

type LocalSink struct {
	directory       string
	recordDirectory string
	markerDirectory string
}

func NewLocalSink(options LocalOptions) (*LocalSink, error) {
	if strings.TrimSpace(options.Directory) == "" {
		return nil, fmt.Errorf("local sink directory is required")
	}
	directory, err := filepath.Abs(options.Directory)
	if err != nil {
		return nil, fmt.Errorf("resolve local sink directory: %w", err)
	}
	sink := &LocalSink{
		directory:       directory,
		recordDirectory: filepath.Join(directory, "records"),
		markerDirectory: filepath.Join(directory, "deliveries"),
	}
	if err := sink.ensureDirectories(); err != nil {
		return nil, err
	}
	return sink, nil
}

func (sink *LocalSink) Health(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return sink.ensureDirectories()
}

func (sink *LocalSink) LookupDelivery(ctx context.Context, delivery Delivery) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	key := delivery.IdempotencyKey
	if !validSHA256(key) {
		return false, fmt.Errorf("local sink idempotency key must be SHA-256")
	}
	info, err := os.Lstat(filepath.Join(sink.markerDirectory, key+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect local delivery marker: %w", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		return false, fmt.Errorf("local delivery marker is not an owner-only regular file")
	}
	return true, nil
}

func (sink *LocalSink) UpsertCredential(ctx context.Context, delivery Delivery) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	credential := delivery.Credential
	if !localRecordID.MatchString(credential.ID) || !validSHA256(delivery.IdempotencyKey) {
		return fmt.Errorf("local delivery identity is invalid")
	}
	if _, err := validateCredential(credential); err != nil {
		return fmt.Errorf("validate local credential: %w", err)
	}
	document := map[string]any{
		"schemaVersion": "v1",
		"credential": map[string]any{
			"credentialId":      credential.ID,
			"dedupeKey":         credential.DedupeKey,
			"siteId":            credential.SiteID,
			"protocol":          credential.Protocol,
			"platform":          credential.Platform,
			"apiBaseUrl":        credential.APIBaseURL,
			"secretRef":         credential.SecretRef,
			"payload":           credential.Payload,
			"sourceIdentityRef": credential.SourceIdentityRef,
			"sourceJobId":       credential.SourceJobID,
			"sourceAttemptId":   credential.SourceAttemptID,
			"profileRevisionId": credential.ProfileRevisionID,
		},
	}
	encoded, err := json.MarshalIndent(document, "", "  ")
	if err != nil {
		return fmt.Errorf("encode local credential record: %w", err)
	}
	encoded = append(encoded, '\n')
	if err := writePrivateFile(
		filepath.Join(sink.recordDirectory, credential.ID+".json"),
		encoded,
	); err != nil {
		return err
	}
	marker, err := json.Marshal(map[string]string{
		"credentialId":   credential.ID,
		"idempotencyKey": delivery.IdempotencyKey,
	})
	if err != nil {
		return fmt.Errorf("encode local delivery marker: %w", err)
	}
	return writePrivateFile(
		filepath.Join(sink.markerDirectory, delivery.IdempotencyKey+".json"),
		append(marker, '\n'),
	)
}

func (sink *LocalSink) ExportRedacted(ctx context.Context, writer io.Writer) error {
	if writer == nil {
		return fmt.Errorf("redacted export writer is required")
	}
	entries, err := os.ReadDir(sink.recordDirectory)
	if err != nil {
		return fmt.Errorf("list local credential records: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".json") {
			names = append(names, entry.Name())
		}
	}
	sort.Strings(names)
	encoder := json.NewEncoder(writer)
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		encoded, err := os.ReadFile(filepath.Join(sink.recordDirectory, name))
		if err != nil {
			return fmt.Errorf("read local credential record: %w", err)
		}
		var document any
		if err := json.Unmarshal(encoded, &document); err != nil {
			return fmt.Errorf("decode local credential record: %w", err)
		}
		if err := encoder.Encode(redactExportValue("", document)); err != nil {
			return fmt.Errorf("write redacted local credential record: %w", err)
		}
	}
	return nil
}

func (sink *LocalSink) ensureDirectories() error {
	for _, directory := range []string{sink.directory, sink.recordDirectory, sink.markerDirectory} {
		info, err := os.Lstat(directory)
		if errors.Is(err, os.ErrNotExist) {
			if err := os.MkdirAll(directory, 0o700); err != nil {
				return fmt.Errorf("create local sink directory: %w", err)
			}
			info, err = os.Lstat(directory)
		}
		if err != nil {
			return fmt.Errorf("inspect local sink directory: %w", err)
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("local sink path must be a directory without symlinks")
		}
		if err := os.Chmod(directory, 0o700); err != nil {
			return fmt.Errorf("restrict local sink directory: %w", err)
		}
	}
	return nil
}

func writePrivateFile(path string, content []byte) error {
	if existing, err := os.ReadFile(path); err == nil {
		if !bytes.Equal(existing, content) {
			return fmt.Errorf("local sink record conflicts with existing content")
		}
		return os.Chmod(path, 0o600)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect existing local sink record: %w", err)
	}
	temporary, err := os.CreateTemp(filepath.Dir(path), ".keypool-local-*")
	if err != nil {
		return fmt.Errorf("create local sink temporary file: %w", err)
	}
	temporaryPath := temporary.Name()
	defer func() { _ = os.Remove(temporaryPath) }()
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("restrict local sink temporary file: %w", err)
	}
	if _, err := temporary.Write(content); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("write local sink temporary file: %w", err)
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("sync local sink temporary file: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("close local sink temporary file: %w", err)
	}
	if err := os.Rename(temporaryPath, path); err != nil {
		return fmt.Errorf("install local sink record: %w", err)
	}
	return os.Chmod(path, 0o600)
}

func redactExportValue(key string, value any) any {
	if sensitiveExportField(key) {
		return secrets.RedactedMarker
	}
	switch typed := value.(type) {
	case map[string]any:
		redacted := make(map[string]any, len(typed))
		for childKey, child := range typed {
			redacted[childKey] = redactExportValue(childKey, child)
		}
		return redacted
	case []any:
		redacted := make([]any, len(typed))
		for index, child := range typed {
			redacted[index] = redactExportValue(key, child)
		}
		return redacted
	default:
		return value
	}
}

func sensitiveExportField(key string) bool {
	switch strings.ToLower(key) {
	case "secretref", "secret", "apikey", "api_key", "key", "password", "cookie", "cookies", "token":
		return true
	default:
		return false
	}
}
