package secrets

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseReferenceAcceptsSupportedSchemes(t *testing.T) {
	tests := []struct {
		raw     string
		scheme  string
		locator string
	}{
		{raw: "env://EXAMPLE_TOKEN", scheme: SchemeEnv, locator: "EXAMPLE_TOKEN"},
		{raw: "file:///run/secrets/example-token", scheme: SchemeFile, locator: "/run/secrets/example-token"},
		{raw: "keyring://keypool/example-token", scheme: SchemeKeyring, locator: "keypool/example-token"},
		{raw: "docker-secret://example-token", scheme: SchemeDockerSecret, locator: "example-token"},
	}

	for _, test := range tests {
		t.Run(test.scheme, func(t *testing.T) {
			reference, err := ParseReference(test.raw)
			if err != nil {
				t.Fatalf("parse reference: %v", err)
			}
			if reference.Scheme != test.scheme || reference.Locator != test.locator {
				t.Fatalf("reference=%#v want scheme=%q locator=%q", reference, test.scheme, test.locator)
			}
			if reference.String() != test.raw {
				t.Fatalf("reference string=%q want %q", reference.String(), test.raw)
			}
		})
	}
}

func TestParseReferenceRejectsUnsupportedOrUnsafeValues(t *testing.T) {
	for _, raw := range []string{
		"",
		"EXAMPLE_TOKEN",
		"https://site.invalid/token",
		"env://",
		"env://NOT VALID",
		"file://relative/path",
		"docker-secret://../example-token",
		"docker-secret://nested/example-token",
	} {
		t.Run(raw, func(t *testing.T) {
			if _, err := ParseReference(raw); err == nil {
				t.Fatalf("unsafe reference %q was accepted", raw)
			}
		})
	}
}

func TestResolverSupportsEnvironmentFileKeyringAndDockerSecrets(t *testing.T) {
	ctx := context.Background()
	t.Setenv("KEYPOOL_TEST_TOKEN", "environment-secret")

	secretDirectory := t.TempDir()
	filePath := filepath.Join(secretDirectory, "file-token")
	if err := os.WriteFile(filePath, []byte("file-secret"), 0o600); err != nil {
		t.Fatalf("write file secret: %v", err)
	}
	dockerDirectory := filepath.Join(t.TempDir(), "docker-secrets")
	if err := os.Mkdir(dockerDirectory, 0o700); err != nil {
		t.Fatalf("create Docker secret directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dockerDirectory, "docker-token"), []byte("docker-secret"), 0o444); err != nil {
		t.Fatalf("write Docker secret: %v", err)
	}

	resolver := NewResolver(ResolverOptions{
		Keyring: fakeKeyring{values: map[string][]byte{
			"keypool/token": []byte("keyring-secret"),
		}},
		DockerSecretsDirectory: dockerDirectory,
	})
	tests := []struct {
		reference string
		want      string
	}{
		{reference: "env://KEYPOOL_TEST_TOKEN", want: "environment-secret"},
		{reference: "file://" + filePath, want: "file-secret"},
		{reference: "keyring://keypool/token", want: "keyring-secret"},
		{reference: "docker-secret://docker-token", want: "docker-secret"},
	}

	for _, test := range tests {
		t.Run(test.reference, func(t *testing.T) {
			reference, err := ParseReference(test.reference)
			if err != nil {
				t.Fatalf("parse reference: %v", err)
			}
			secret, err := resolver.Resolve(ctx, reference)
			if err != nil {
				t.Fatalf("resolve reference: %v", err)
			}
			if string(secret) != test.want {
				t.Fatalf("resolved secret=%q want %q", secret, test.want)
			}
			Wipe(secret)
			for index, value := range secret {
				if value != 0 {
					t.Fatalf("secret byte %d was not wiped", index)
				}
			}
		})
	}
}

func TestResolverRejectsInsecureFilesAndUnavailableProviders(t *testing.T) {
	ctx := context.Background()
	insecurePath := filepath.Join(t.TempDir(), "insecure-token")
	if err := os.WriteFile(insecurePath, []byte("must-not-appear-in-error"), 0o600); err != nil {
		t.Fatalf("write insecure fixture: %v", err)
	}
	if err := os.Chmod(insecurePath, 0o644); err != nil {
		t.Fatalf("make fixture insecure: %v", err)
	}

	resolver := NewResolver(ResolverOptions{})
	_, err := resolver.Resolve(ctx, Reference{Scheme: SchemeFile, Locator: insecurePath})
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "permission") {
		t.Fatalf("insecure file error=%v", err)
	}
	if strings.Contains(err.Error(), "must-not-appear-in-error") {
		t.Fatalf("secret leaked in error: %v", err)
	}

	for _, reference := range []Reference{
		{Scheme: SchemeEnv, Locator: "KEYPOOL_MISSING_TOKEN"},
		{Scheme: SchemeKeyring, Locator: "keypool/missing"},
		{Scheme: "https", Locator: "site.invalid/token"},
	} {
		if _, err := resolver.Resolve(ctx, reference); err == nil {
			t.Fatalf("unavailable reference %#v was resolved", reference)
		}
	}
}

type fakeKeyring struct {
	values map[string][]byte
}

func (keyring fakeKeyring) Lookup(_ context.Context, locator string) ([]byte, error) {
	value, ok := keyring.values[locator]
	if !ok {
		return nil, errors.New("keyring item not found")
	}
	return append([]byte(nil), value...), nil
}
