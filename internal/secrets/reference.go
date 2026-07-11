package secrets

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	SchemeEnv          = "env"
	SchemeFile         = "file"
	SchemeKeyring      = "keyring"
	SchemeDockerSecret = "docker-secret"
)

var environmentNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

type Reference struct {
	Scheme  string
	Locator string
}

func ParseReference(raw string) (Reference, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return Reference{}, fmt.Errorf("secret reference is empty or contains surrounding whitespace")
	}
	scheme, locator, found := strings.Cut(raw, "://")
	if !found {
		return Reference{}, fmt.Errorf("secret reference must use a supported scheme")
	}
	reference := Reference{Scheme: scheme, Locator: locator}
	if err := reference.validate(); err != nil {
		return Reference{}, err
	}
	return reference, nil
}

func (reference Reference) String() string {
	return reference.Scheme + "://" + reference.Locator
}

func (reference Reference) validate() error {
	if reference.Locator == "" || strings.ContainsAny(reference.Locator, "\x00\r\n?#") {
		return fmt.Errorf("invalid %s secret reference locator", reference.Scheme)
	}
	switch reference.Scheme {
	case SchemeEnv:
		if !environmentNamePattern.MatchString(reference.Locator) {
			return fmt.Errorf("invalid environment secret reference locator")
		}
	case SchemeFile:
		if !filepath.IsAbs(reference.Locator) {
			return fmt.Errorf("file secret reference must be absolute")
		}
	case SchemeKeyring:
		if strings.TrimSpace(reference.Locator) != reference.Locator {
			return fmt.Errorf("invalid keyring secret reference locator")
		}
	case SchemeDockerSecret:
		if filepath.Base(reference.Locator) != reference.Locator || reference.Locator == "." {
			return fmt.Errorf("Docker secret reference must contain one secret name")
		}
	default:
		return fmt.Errorf("unsupported secret reference scheme %q", reference.Scheme)
	}
	return nil
}
