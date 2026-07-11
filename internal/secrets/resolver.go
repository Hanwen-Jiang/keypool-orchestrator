package secrets

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const (
	defaultDockerSecretsDirectory = "/run/secrets"
	defaultMaxSecretBytes         = 64 * 1024
)

type Resolver interface {
	Resolve(context.Context, Reference) ([]byte, error)
}

type Keyring interface {
	Lookup(context.Context, string) ([]byte, error)
}

type ResolverOptions struct {
	LookupEnv              func(string) (string, bool)
	Keyring                Keyring
	DockerSecretsDirectory string
	MaxSecretBytes         int64
}

type resolver struct {
	lookupEnv              func(string) (string, bool)
	keyring                Keyring
	dockerSecretsDirectory string
	maxSecretBytes         int64
}

func NewResolver(options ResolverOptions) Resolver {
	lookupEnv := options.LookupEnv
	if lookupEnv == nil {
		lookupEnv = os.LookupEnv
	}
	dockerSecretsDirectory := options.DockerSecretsDirectory
	if dockerSecretsDirectory == "" {
		dockerSecretsDirectory = defaultDockerSecretsDirectory
	}
	maxSecretBytes := options.MaxSecretBytes
	if maxSecretBytes <= 0 {
		maxSecretBytes = defaultMaxSecretBytes
	}
	return &resolver{
		lookupEnv:              lookupEnv,
		keyring:                options.Keyring,
		dockerSecretsDirectory: dockerSecretsDirectory,
		maxSecretBytes:         maxSecretBytes,
	}
}

func (instance *resolver) Resolve(ctx context.Context, reference Reference) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := reference.validate(); err != nil {
		return nil, err
	}

	var (
		value []byte
		err   error
	)
	switch reference.Scheme {
	case SchemeEnv:
		var found bool
		var environmentValue string
		environmentValue, found = instance.lookupEnv(reference.Locator)
		if !found {
			return nil, fmt.Errorf("environment secret %q is not set", reference.Locator)
		}
		value = []byte(environmentValue)
	case SchemeFile:
		value, err = readSecretFile(reference.Locator, instance.maxSecretBytes, true)
	case SchemeKeyring:
		if instance.keyring == nil {
			return nil, fmt.Errorf("keyring provider is not configured")
		}
		var providerValue []byte
		providerValue, err = instance.keyring.Lookup(ctx, reference.Locator)
		value = append([]byte(nil), providerValue...)
	case SchemeDockerSecret:
		path := filepath.Join(instance.dockerSecretsDirectory, reference.Locator)
		value, err = readSecretFile(path, instance.maxSecretBytes, false)
	default:
		return nil, fmt.Errorf("unsupported secret reference scheme %q", reference.Scheme)
	}
	if err != nil {
		Wipe(value)
		return nil, fmt.Errorf("resolve %s secret reference: %w", reference.Scheme, err)
	}
	if err := ctx.Err(); err != nil {
		Wipe(value)
		return nil, err
	}
	if len(value) == 0 {
		return nil, fmt.Errorf("resolved %s secret is empty", reference.Scheme)
	}
	if int64(len(value)) > instance.maxSecretBytes {
		Wipe(value)
		return nil, fmt.Errorf("resolved %s secret exceeds size limit", reference.Scheme)
	}
	return value, nil
}

func readSecretFile(path string, maxBytes int64, requireOwnerOnly bool) ([]byte, error) {
	pathInfo, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("inspect secret file: %w", err)
	}
	if pathInfo.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("secret file symlinks are not allowed")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open secret file: %w", err)
	}
	defer file.Close()

	fileInfo, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("inspect opened secret file: %w", err)
	}
	if !os.SameFile(pathInfo, fileInfo) || !fileInfo.Mode().IsRegular() {
		return nil, fmt.Errorf("secret path must identify one regular file")
	}
	permissions := fileInfo.Mode().Perm()
	if requireOwnerOnly && permissions&0o077 != 0 {
		return nil, fmt.Errorf("secret file permissions %04o must be owner-only", permissions)
	}
	if fileInfo.Size() > maxBytes {
		return nil, fmt.Errorf("secret file exceeds size limit")
	}
	value, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read secret file: %w", err)
	}
	if int64(len(value)) > maxBytes {
		Wipe(value)
		return nil, fmt.Errorf("secret file exceeds size limit")
	}
	return value, nil
}
