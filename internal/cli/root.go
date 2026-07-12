package cli

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/mcp"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/spf13/cobra"
)

type Dependencies struct {
	DataDirectory               string
	DatabasePath                string
	Stdout                      io.Writer
	Stderr                      io.Writer
	Random                      io.Reader
	Now                         func() time.Time
	ManagedHTTPClient           *http.Client
	ManagedSecretResolver       secrets.Resolver
	ManagedVerificationCommands mcp.FixedCommandRunner
}

type application struct {
	dataDirectory               string
	databaseOverride            string
	stdout                      io.Writer
	stderr                      io.Writer
	random                      io.Reader
	now                         func() time.Time
	managedHTTPClient           *http.Client
	managedSecretResolver       secrets.Resolver
	managedVerificationCommands mcp.FixedCommandRunner
}

func NewRoot(dependencies Dependencies) *cobra.Command {
	dataDirectory := dependencies.DataDirectory
	if dataDirectory == "" {
		dataDirectory = os.Getenv("KEYPOOL_DATA_DIR")
		if dataDirectory == "" {
			configDirectory, err := os.UserConfigDir()
			if err != nil {
				configDirectory = "."
			}
			dataDirectory = filepath.Join(configDirectory, "keypool-orchestrator")
		}
	}
	stdout := dependencies.Stdout
	if stdout == nil {
		stdout = os.Stdout
	}
	stderr := dependencies.Stderr
	if stderr == nil {
		stderr = os.Stderr
	}
	randomSource := dependencies.Random
	if randomSource == nil {
		randomSource = rand.Reader
	}
	now := dependencies.Now
	if now == nil {
		now = time.Now
	}
	app := &application{
		dataDirectory:               dataDirectory,
		databaseOverride:            dependencies.DatabasePath,
		stdout:                      stdout,
		stderr:                      stderr,
		random:                      randomSource,
		now:                         now,
		managedHTTPClient:           dependencies.ManagedHTTPClient,
		managedSecretResolver:       dependencies.ManagedSecretResolver,
		managedVerificationCommands: dependencies.ManagedVerificationCommands,
	}
	root := &cobra.Command{
		Use:           "poolctl",
		Short:         "Manage the Keypool Orchestrator",
		SilenceErrors: true,
		SilenceUsage:  true,
	}
	root.SetOut(stderr)
	root.SetErr(stderr)
	root.CompletionOptions.DisableDefaultCmd = true
	root.PersistentFlags().StringVar(&app.dataDirectory, "data-dir", app.dataDirectory, "controller data directory")
	root.PersistentFlags().StringVar(&app.databaseOverride, "database", app.databaseOverride, "SQLite database path")
	root.AddCommand(
		app.newHealthCommand(),
		app.newInitCommand(),
		app.newConnectorCommand(),
		app.newSiteCommand(),
		app.newProfileCommand(),
		app.newLegacyCommand(),
		app.newDiagnosticsCommand(),
		app.newProposalCommand(),
		app.newRunCommand(),
	)
	return root
}

func (app *application) databasePath() string {
	if app.databaseOverride != "" {
		return app.databaseOverride
	}
	return filepath.Join(app.dataDirectory, "keypool.db")
}

func (app *application) openDatabase(ctx context.Context) (*sql.DB, error) {
	databaseHandle, err := database.Open(ctx, app.databasePath(), database.Options{})
	if err != nil {
		return nil, err
	}
	return databaseHandle, nil
}

func (app *application) openReadOnlyDatabase(ctx context.Context) (*sql.DB, error) {
	databaseHandle, err := database.OpenReadOnly(ctx, app.databasePath(), database.Options{})
	if err != nil {
		return nil, err
	}
	return databaseHandle, nil
}

func (app *application) progress(format string, values ...any) {
	_, _ = fmt.Fprintf(app.stderr, format+"\n", values...)
}
