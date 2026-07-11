package cli

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/spf13/cobra"
)

type connectorResult struct {
	ID        string `json:"id"`
	Kind      string `json:"kind"`
	Version   string `json:"version"`
	CreatedAt string `json:"createdAt"`
	UpdatedAt string `json:"updatedAt"`
}

func (app *application) newConnectorCommand() *cobra.Command {
	command := &cobra.Command{Use: "connector", Short: "Manage connector manifests"}
	command.AddCommand(app.newConnectorAddCommand())
	return command
}

func (app *application) newConnectorAddCommand() *cobra.Command {
	var manifestJSON string
	command := &cobra.Command{
		Use:   "add <kind>",
		Short: "Install a validated connector manifest",
		Args:  cobra.ExactArgs(1),
		RunE: func(command *cobra.Command, args []string) error {
			manifest, err := decodeJSONObject(manifestJSON)
			if err != nil {
				return fmt.Errorf("decode connector manifest: %w", err)
			}
			if err := contracts.ValidateV1("connector-manifest", manifest); err != nil {
				return err
			}
			connectorID, err := requiredManifestString(manifest, "connectorId")
			if err != nil {
				return err
			}
			kind, err := requiredManifestString(manifest, "kind")
			if err != nil {
				return err
			}
			if kind != args[0] {
				return fmt.Errorf("connector manifest kind %q does not match requested kind %q", kind, args[0])
			}
			version, err := requiredManifestString(manifest, "version")
			if err != nil {
				return err
			}
			canonical, err := json.Marshal(manifest)
			if err != nil {
				return fmt.Errorf("encode connector manifest: %w", err)
			}
			databaseHandle, err := app.openDatabase(command.Context())
			if err != nil {
				return err
			}
			defer databaseHandle.Close()
			now := app.now().UTC().Format(time.RFC3339Nano)
			if _, err := databaseHandle.ExecContext(command.Context(), `
				INSERT INTO connectors(id, kind, current_version, manifest_json, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?, ?)`,
				connectorID,
				kind,
				version,
				string(canonical),
				now,
				now,
			); err != nil {
				return fmt.Errorf("install connector %q: %w", connectorID, err)
			}
			app.progress("installed connector %s version %s", connectorID, version)
			return app.writeResult(connectorResult{
				ID:        connectorID,
				Kind:      kind,
				Version:   version,
				CreatedAt: now,
				UpdatedAt: now,
			})
		},
	}
	command.Flags().StringVar(&manifestJSON, "manifest-json", "", "connector manifest JSON object")
	return command
}

func requiredManifestString(manifest map[string]any, field string) (string, error) {
	value, ok := manifest[field].(string)
	if !ok || value == "" {
		return "", fmt.Errorf("manifest field %q must be a non-empty string", field)
	}
	return value, nil
}
