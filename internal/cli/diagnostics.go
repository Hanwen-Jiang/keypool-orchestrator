package cli

import (
	"fmt"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/diagnostics"
	"github.com/spf13/cobra"
)

type diagnosticBuildResult struct {
	SchemaVersion string `json:"schemaVersion"`
	GeneratedAt   string `json:"generatedAt"`
	ContentSHA256 string `json:"contentSha256"`
	EventCount    int    `json:"eventCount"`
	ArtifactCount int    `json:"artifactCount"`
}

func (app *application) newDiagnosticsCommand() *cobra.Command {
	command := &cobra.Command{Use: "diagnostics", Short: "Build sanitized diagnostic bundles"}
	command.AddCommand(app.newDiagnosticsBuildCommand())
	return command
}

func (app *application) newDiagnosticsBuildCommand() *cobra.Command {
	var runID, attemptID, output string
	command := &cobra.Command{
		Use:   "build",
		Short: "Build an owner-only bundle for one persisted run attempt",
		Args:  cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			if runID == "" || attemptID == "" || output == "" {
				return fmt.Errorf("--run-id, --attempt-id, and --output are required")
			}
			databaseHandle, err := app.openReadOnlyDatabase(command.Context())
			if err != nil {
				return err
			}
			defer databaseHandle.Close()
			service, err := diagnostics.NewDatabaseService(
				databaseHandle,
				diagnostics.DatabaseServiceOptions{Now: app.now},
			)
			if err != nil {
				return err
			}
			bundle, err := service.Build(command.Context(), diagnostics.DatabaseBuildInput{
				RunID: runID, AttemptID: attemptID, Destination: output,
			})
			if err != nil {
				return err
			}
			app.progress(
				"diagnostic bundle contains %d events and %d artifacts",
				len(bundle.Events), len(bundle.Artifacts),
			)
			return app.writeResult(diagnosticBuildResult{
				SchemaVersion: "v1",
				GeneratedAt:   bundle.GeneratedAt,
				ContentSHA256: bundle.ContentSHA256,
				EventCount:    len(bundle.Events),
				ArtifactCount: len(bundle.Artifacts),
			})
		},
	}
	command.Flags().StringVar(&runID, "run-id", "", "persisted run ID")
	command.Flags().StringVar(&attemptID, "attempt-id", "", "attempt ID belonging to the run")
	command.Flags().StringVar(&output, "output", "", "diagnostic bundle output path")
	return command
}
