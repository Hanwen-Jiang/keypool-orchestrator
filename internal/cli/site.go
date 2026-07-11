package cli

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/contracts"
	"github.com/spf13/cobra"
)

type siteResult struct {
	ID        string `json:"id"`
	URL       string `json:"url"`
	APIURL    string `json:"apiUrl"`
	Version   string `json:"version"`
	CreatedAt string `json:"createdAt"`
	UpdatedAt string `json:"updatedAt"`
}

func (app *application) newSiteCommand() *cobra.Command {
	command := &cobra.Command{Use: "site", Short: "Manage site manifests"}
	command.AddCommand(app.newSiteAddCommand())
	return command
}

func (app *application) newSiteAddCommand() *cobra.Command {
	var manifestJSON string
	command := &cobra.Command{
		Use:   "add <url>",
		Short: "Install a validated site manifest",
		Args:  cobra.ExactArgs(1),
		RunE: func(command *cobra.Command, args []string) error {
			manifest, err := decodeJSONObject(manifestJSON)
			if err != nil {
				return fmt.Errorf("decode site manifest: %w", err)
			}
			if err := contracts.ValidateV1("site-manifest", manifest); err != nil {
				return err
			}
			siteID, err := requiredManifestString(manifest, "siteId")
			if err != nil {
				return err
			}
			version, err := requiredManifestString(manifest, "version")
			if err != nil {
				return err
			}
			origins, ok := manifest["origins"].(map[string]any)
			if !ok {
				return fmt.Errorf("site manifest origins must be an object")
			}
			siteURL, err := requiredManifestString(origins, "site")
			if err != nil {
				return err
			}
			if siteURL != args[0] {
				return fmt.Errorf("site manifest URL %q does not match requested URL %q", siteURL, args[0])
			}
			apiURL, err := requiredManifestString(origins, "api")
			if err != nil {
				return err
			}
			canonical, err := json.Marshal(manifest)
			if err != nil {
				return fmt.Errorf("encode site manifest: %w", err)
			}
			databaseHandle, err := app.openDatabase(command.Context())
			if err != nil {
				return err
			}
			defer databaseHandle.Close()
			now := app.now().UTC().Format(time.RFC3339Nano)
			if _, err := databaseHandle.ExecContext(command.Context(), `
				INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
				VALUES (?, ?, ?, ?, ?)`,
				siteID,
				version,
				string(canonical),
				now,
				now,
			); err != nil {
				return fmt.Errorf("install site %q: %w", siteID, err)
			}
			app.progress("installed site %s version %s", siteID, version)
			return app.writeResult(siteResult{
				ID:        siteID,
				URL:       siteURL,
				APIURL:    apiURL,
				Version:   version,
				CreatedAt: now,
				UpdatedAt: now,
			})
		},
	}
	command.Flags().StringVar(&manifestJSON, "manifest-json", "", "site manifest JSON object")
	return command
}
