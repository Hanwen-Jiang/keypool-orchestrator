package workers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func (supervisor *Supervisor) resolveDispatchSecrets(
	ctx context.Context,
	input DispatchInput,
) (contracts.JobRequest, secrets.Redactor, func(), error) {
	request := input.Request
	if len(request.TransientSecrets) != 0 {
		return contracts.JobRequest{}, nil, nil, fmt.Errorf("dispatch request must not contain pre-resolved transient secrets")
	}
	request.TransientSecrets = make(
		map[string]string,
		len(input.SecretReferences)+len(input.RuntimeSecrets),
	)
	redactor := secrets.NewRedactor()
	forget := func() {
		for name := range request.TransientSecrets {
			request.TransientSecrets[name] = ""
			delete(request.TransientSecrets, name)
		}
	}
	runtimeNames := make([]string, 0, len(input.RuntimeSecrets))
	for name := range input.RuntimeSecrets {
		runtimeNames = append(runtimeNames, name)
	}
	sort.Strings(runtimeNames)
	for _, name := range runtimeNames {
		value := input.RuntimeSecrets[name]
		if !validRuntimeSecret(name, value) {
			forget()
			return contracts.JobRequest{}, nil, nil, fmt.Errorf("runtime transient secret is invalid")
		}
		if _, exists := input.SecretReferences[name]; exists {
			forget()
			return contracts.JobRequest{}, nil, nil, fmt.Errorf("transient secret name is duplicated")
		}
		redactor.AddSecret(value)
		request.TransientSecrets[name] = string(value)
	}
	if len(input.SecretReferences) == 0 {
		return request, redactor, forget, nil
	}
	if supervisor.resolver == nil {
		return contracts.JobRequest{}, nil, nil, fmt.Errorf("secret resolver is required for dispatch references")
	}
	names := make([]string, 0, len(input.SecretReferences))
	for name := range input.SecretReferences {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if strings.TrimSpace(name) == "" {
			forget()
			return contracts.JobRequest{}, nil, nil, fmt.Errorf("transient secret name is required")
		}
		value, err := supervisor.resolver.Resolve(ctx, input.SecretReferences[name])
		if err != nil {
			forget()
			return contracts.JobRequest{}, nil, nil, fmt.Errorf("resolve transient secret %q: %w", name, err)
		}
		redactor.AddSecret(value)
		request.TransientSecrets[name] = string(value)
		secrets.Wipe(value)
	}
	return request, redactor, forget, nil
}

func validRuntimeSecret(name string, value []byte) bool {
	if name == strings.Join([]string{"github", "proxy"}, ".") {
		if len(value) == 0 || len(value) > 4096 || !utf8.Valid(value) ||
			bytes.IndexFunc(value, func(character rune) bool {
				return character < 0x20 || character == 0x7f
			}) >= 0 {
			return false
		}
		parsed, err := url.Parse(string(value))
		return err == nil && parsed.Host != "" &&
			(parsed.Scheme == "http" || parsed.Scheme == "https" || parsed.Scheme == "socks5")
	}
	allowedName := name == strings.Join([]string{"github", "broker", "token"}, ".") ||
		name == strings.Join([]string{"github", "broker", "challenge", "token"}, ".")
	if !allowedName || len(value) != 43 {
		return false
	}
	for _, character := range value {
		if (character < 'a' || character > 'z') &&
			(character < 'A' || character > 'Z') &&
			(character < '0' || character > '9') && character != '-' && character != '_' {
			return false
		}
	}
	return true
}

func redactJSONStrings(value any, redactor secrets.Redactor) error {
	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("encode value for redaction: %w", err)
	}
	var document any
	if err := json.Unmarshal(encoded, &document); err != nil {
		return fmt.Errorf("decode value for redaction: %w", err)
	}
	document = redactDocument(document, redactor)
	redacted, err := json.Marshal(document)
	if err != nil {
		return fmt.Errorf("encode redacted value: %w", err)
	}
	if err := json.Unmarshal(redacted, value); err != nil {
		return fmt.Errorf("decode redacted value: %w", err)
	}
	return nil
}

func redactDocument(value any, redactor secrets.Redactor) any {
	switch typed := value.(type) {
	case string:
		return redactor.RedactString(typed)
	case []any:
		for index, item := range typed {
			typed[index] = redactDocument(item, redactor)
		}
		return typed
	case map[string]any:
		for key, item := range typed {
			typed[key] = redactDocument(item, redactor)
		}
		return typed
	default:
		return value
	}
}

func validateEventArtifactPaths(runDirectory string, event contracts.JobEvent) error {
	for _, artifact := range event.Artifacts {
		if err := validateArtifactPath(runDirectory, artifact.Path); err != nil {
			return err
		}
	}
	return nil
}

func validateResultArtifactPaths(runDirectory string, result contracts.JobResult) error {
	for _, artifactPath := range result.Diagnostics.ArtifactRefs {
		if err := validateArtifactPath(runDirectory, artifactPath); err != nil {
			return err
		}
	}
	return nil
}

func validateArtifactPath(runDirectory, relativePath string) error {
	if !filepath.IsAbs(runDirectory) || relativePath == "" {
		return fmt.Errorf("%w: run directory must be absolute and artifact path non-empty", ErrArtifactPath)
	}
	nativePath := filepath.FromSlash(relativePath)
	cleaned := filepath.Clean(nativePath)
	if filepath.IsAbs(nativePath) ||
		filepath.VolumeName(nativePath) != "" ||
		cleaned == "." ||
		cleaned == ".." ||
		strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%w: %q", ErrArtifactPath, relativePath)
	}
	absoluteRun, err := filepath.Abs(runDirectory)
	if err != nil {
		return fmt.Errorf("%w: resolve run directory: %v", ErrArtifactPath, err)
	}
	candidate := filepath.Join(absoluteRun, cleaned)
	relative, err := filepath.Rel(absoluteRun, candidate)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%w: %q", ErrArtifactPath, relativePath)
	}
	realRun, err := filepath.EvalSymlinks(absoluteRun)
	if err != nil {
		return fmt.Errorf("%w: evaluate run directory: %v", ErrArtifactPath, err)
	}
	existing := candidate
	for {
		_, statErr := os.Lstat(existing)
		if statErr == nil {
			break
		}
		if !errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("%w: inspect artifact parent: %v", ErrArtifactPath, statErr)
		}
		parent := filepath.Dir(existing)
		if parent == existing {
			return fmt.Errorf("%w: no existing artifact parent", ErrArtifactPath)
		}
		existing = parent
	}
	realExisting, err := filepath.EvalSymlinks(existing)
	if err != nil {
		return fmt.Errorf("%w: evaluate artifact parent: %v", ErrArtifactPath, err)
	}
	relative, err = filepath.Rel(realRun, realExisting)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%w: symlink escape for %q", ErrArtifactPath, relativePath)
	}
	return nil
}
