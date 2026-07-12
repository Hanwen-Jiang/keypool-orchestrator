package cli

import (
	"fmt"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/importer"
	"github.com/spf13/cobra"
)

type legacyImportResult struct {
	SchemaVersion         string          `json:"schemaVersion"`
	Report                importer.Report `json:"report"`
	QueuedCredentialCount int             `json:"queuedCredentialCount"`
	QueuedDeliveryCount   int             `json:"queuedDeliveryCount"`
}

func (app *application) newLegacyCommand() *cobra.Command {
	command := &cobra.Command{Use: "legacy", Short: "Import supported legacy credential records"}
	command.AddCommand(app.newLegacyImportCommand())
	return command
}

func (app *application) newLegacyImportCommand() *cobra.Command {
	var sources []string
	var profileRevisionID, siteVersion, secretDirectory, sinkID, mappingJSON string
	var confirmImport bool
	command := &cobra.Command{
		Use:   "import",
		Short: "Queue a confirmed legacy credential import",
		Args:  cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			if !confirmImport {
				return fmt.Errorf("--confirm-import is required before reading sources or changing state")
			}
			if len(sources) == 0 || profileRevisionID == "" || siteVersion == "" ||
				secretDirectory == "" || sinkID == "" || mappingJSON == "" {
				return fmt.Errorf("--source, --profile-revision, --site-version, --secret-directory, --sink-id, and --mapping-json are required")
			}
			mapping, err := decodeJSONObject(mappingJSON)
			if err != nil {
				return fmt.Errorf("decode legacy sink mapping: %w", err)
			}
			databaseHandle, err := app.openDatabase(command.Context())
			if err != nil {
				return err
			}
			defer databaseHandle.Close()
			service, err := importer.NewDatabaseService(
				databaseHandle,
				importer.DatabaseServiceOptions{Now: app.now},
			)
			if err != nil {
				return err
			}
			result, err := service.Execute(command.Context(), importer.DatabaseImportInput{
				SourcePaths:       sources,
				ProfileRevisionID: profileRevisionID,
				SiteVersion:       siteVersion,
				SecretDirectory:   secretDirectory,
				SinkID:            sinkID,
				Mapping:           mapping,
			})
			if err != nil {
				return err
			}
			app.progress(
				"legacy import processed %d records and queued %d credentials with %d deliveries",
				result.Report.InputCount,
				result.QueuedCredentialCount,
				result.QueuedDeliveryCount,
			)
			return app.writeResult(legacyImportResult{
				SchemaVersion:         "v1",
				Report:                result.Report,
				QueuedCredentialCount: result.QueuedCredentialCount,
				QueuedDeliveryCount:   result.QueuedDeliveryCount,
			})
		},
	}
	command.Flags().StringArrayVar(&sources, "source", nil, "legacy JSONL, NDJSON, JSON, or CSV source; repeatable")
	command.Flags().StringVar(&profileRevisionID, "profile-revision", "", "exact immutable profile revision ID")
	command.Flags().StringVar(&siteVersion, "site-version", "", "installed site manifest version")
	command.Flags().StringVar(&secretDirectory, "secret-directory", "", "owner-only directory for imported credential material")
	command.Flags().StringVar(&sinkID, "sink-id", "", "selected installed sink connector ID")
	command.Flags().StringVar(&mappingJSON, "mapping-json", "", "sink delivery mapping JSON object")
	command.Flags().BoolVar(&confirmImport, "confirm-import", false, "explicitly confirm filesystem and database changes")
	return command
}
