package cli

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"
)

type initResult struct {
	DataDirectory   string   `json:"dataDirectory"`
	DatabasePath    string   `json:"databasePath"`
	APITokenRef     string   `json:"apiTokenRef"`
	ConfigPath      string   `json:"configPath"`
	FixtureProfiles []string `json:"fixtureProfiles,omitempty"`
}

type systemConfig struct {
	DatabasePath string `json:"databasePath"`
	APITokenRef  string `json:"apiTokenRef"`
}

func (app *application) newInitCommand() *cobra.Command {
	var fixture bool
	command := &cobra.Command{
		Use:   "init",
		Short: "Initialize owner-only controller state",
		Args:  cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			return app.initialize(command, fixture)
		},
	}
	command.Flags().Bool("non-interactive", false, "confirm that initialization must not prompt")
	command.Flags().BoolVar(&fixture, "fixture", false, "install sanitized offline fixture profiles")
	return command
}

func (app *application) initialize(command *cobra.Command, fixture bool) error {
	absoluteData, err := filepath.Abs(app.dataDirectory)
	if err != nil {
		return fmt.Errorf("resolve data directory: %w", err)
	}
	app.dataDirectory = absoluteData
	configDirectory := filepath.Join(absoluteData, "config")
	secretDirectory := filepath.Join(absoluteData, "secrets")
	for _, directory := range []string{absoluteData, configDirectory, secretDirectory} {
		if err := ensureRestrictedDirectory(directory); err != nil {
			return err
		}
	}
	tokenPath := filepath.Join(secretDirectory, "api-token")
	if err := ensureAPIToken(tokenPath, app.random); err != nil {
		return err
	}
	absoluteDatabase, err := filepath.Abs(app.databasePath())
	if err != nil {
		return fmt.Errorf("resolve database path: %w", err)
	}
	app.databaseOverride = absoluteDatabase
	tokenReference := "file://" + filepath.ToSlash(tokenPath)
	configPath := filepath.Join(configDirectory, "system.json")
	configJSON, err := json.MarshalIndent(systemConfig{
		DatabasePath: absoluteDatabase,
		APITokenRef:  tokenReference,
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("encode system config: %w", err)
	}
	configJSON = append(configJSON, '\n')
	if err := writeRestrictedAtomic(configPath, configJSON); err != nil {
		return err
	}
	databaseHandle, err := app.openDatabase(command.Context())
	if err != nil {
		return fmt.Errorf("initialize database: %w", err)
	}
	var fixtureProfiles []string
	if fixture {
		fixtureProfiles, err = app.bootstrapFixtures(command.Context(), databaseHandle, absoluteData)
		if err != nil {
			_ = databaseHandle.Close()
			return fmt.Errorf("initialize fixtures: %w", err)
		}
	}
	if err := databaseHandle.Close(); err != nil {
		return fmt.Errorf("close initialized database: %w", err)
	}
	app.progress("initialized controller state at %s", absoluteData)
	return app.writeResult(initResult{
		DataDirectory:   absoluteData,
		DatabasePath:    absoluteDatabase,
		APITokenRef:     tokenReference,
		ConfigPath:      configPath,
		FixtureProfiles: fixtureProfiles,
	})
}

func ensureRestrictedDirectory(path string) error {
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return fmt.Errorf("state directory %q must be a non-symlink directory", path)
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("inspect state directory: %w", err)
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return fmt.Errorf("create state directory: %w", err)
	}
	if err := os.Chmod(path, 0o700); err != nil {
		return fmt.Errorf("restrict state directory: %w", err)
	}
	return nil
}

func ensureAPIToken(path string, randomSource io.Reader) error {
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return fmt.Errorf("API token path must be a regular non-symlink file")
		}
		if err := os.Chmod(path, 0o600); err != nil {
			return fmt.Errorf("restrict existing API token: %w", err)
		}
		return nil
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("inspect API token path: %w", err)
	}
	value := make([]byte, 32)
	if _, err := io.ReadFull(randomSource, value); err != nil {
		return fmt.Errorf("generate API token: %w", err)
	}
	encoded := make([]byte, hex.EncodedLen(len(value))+1)
	hex.Encode(encoded, value)
	encoded[len(encoded)-1] = '\n'
	for index := range value {
		value[index] = 0
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("create API token: %w", err)
	}
	if _, err := file.Write(encoded); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return fmt.Errorf("write API token: %w", err)
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(path)
		return fmt.Errorf("close API token: %w", err)
	}
	for index := range encoded {
		encoded[index] = 0
	}
	return os.Chmod(path, 0o600)
}

func writeRestrictedAtomic(path string, content []byte) error {
	directory := filepath.Dir(path)
	file, err := os.CreateTemp(directory, ".keypool-config-*")
	if err != nil {
		return fmt.Errorf("create config temporary file: %w", err)
	}
	tempPath := file.Name()
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		_ = os.Remove(tempPath)
		return fmt.Errorf("restrict config temporary file: %w", err)
	}
	if _, err := file.Write(content); err != nil {
		_ = file.Close()
		_ = os.Remove(tempPath)
		return fmt.Errorf("write system config: %w", err)
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("close system config: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("install system config: %w", err)
	}
	return os.Chmod(path, 0o600)
}
