package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/spf13/cobra"
)

type profileResult struct {
	RevisionID    string `json:"revisionId"`
	ProfileName   string `json:"profileName"`
	SchemaVersion string `json:"schemaVersion"`
	ContentSHA256 string `json:"contentSha256"`
	CreatedAt     string `json:"createdAt"`
}

type defaultProfileResult struct {
	ProfileName string `json:"profileName"`
	RevisionID  string `json:"revisionId"`
	UpdatedAt   string `json:"updatedAt"`
}

func (app *application) newProfileCommand() *cobra.Command {
	command := &cobra.Command{Use: "profile", Short: "Manage immutable execution profiles"}
	command.AddCommand(
		app.newProfileCreateCommand(),
		app.newProfileListCommand(),
		app.newProfileSetDefaultCommand(),
	)
	return command
}

func (app *application) newProfileCreateCommand() *cobra.Command {
	var name, schemaVersion, configJSON string
	command := &cobra.Command{
		Use:   "create",
		Short: "Create an immutable profile revision",
		Args:  cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			if name == "" {
				return fmt.Errorf("--name is required")
			}
			databaseHandle, err := app.openDatabase(command.Context())
			if err != nil {
				return err
			}
			defer databaseHandle.Close()
			if !command.Flags().Changed("config-json") {
				return app.runProfileWizard(
					command.Context(), command.InOrStdin(), databaseHandle, name, schemaVersion,
				)
			}
			config, err := decodeJSONObject(configJSON)
			if err != nil {
				return err
			}
			service := profiles.NewService(profiles.NewRepository(databaseHandle), profiles.ServiceOptions{Now: app.now})
			revision, err := service.CreateRevision(command.Context(), name, schemaVersion, config)
			if err != nil {
				return err
			}
			app.progress("created profile %s revision %s", revision.ProfileName, revision.ID)
			return app.writeResult(projectProfile(revision))
		},
	}
	command.Flags().StringVar(&name, "name", "", "profile name")
	command.Flags().StringVar(&schemaVersion, "schema-version", "v1", "configuration schema version")
	command.Flags().StringVar(&configJSON, "config-json", "", "profile configuration JSON object; bypasses the guided wizard")
	return command
}

func (app *application) newProfileListCommand() *cobra.Command {
	var name string
	command := &cobra.Command{
		Use:   "list",
		Short: "List immutable profile revisions",
		Args:  cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			databaseHandle, err := app.openDatabase(command.Context())
			if err != nil {
				return err
			}
			defer databaseHandle.Close()
			repository := profiles.NewRepository(databaseHandle)
			var revisions []profiles.Revision
			if name == "" {
				revisions, err = repository.ListAllRevisions(command.Context())
			} else {
				revisions, err = repository.ListRevisions(command.Context(), name)
			}
			if err != nil {
				return err
			}
			results := make([]profileResult, 0, len(revisions))
			for _, revision := range revisions {
				results = append(results, projectProfile(revision))
			}
			return app.writeResult(results)
		},
	}
	command.Flags().StringVar(&name, "name", "", "optional profile name filter")
	return command
}

func (app *application) newProfileSetDefaultCommand() *cobra.Command {
	var revisionID string
	command := &cobra.Command{
		Use:   "set-default <name>",
		Short: "Move the default profile pointer",
		Args:  cobra.ExactArgs(1),
		RunE: func(command *cobra.Command, args []string) error {
			databaseHandle, err := app.openDatabase(command.Context())
			if err != nil {
				return err
			}
			defer databaseHandle.Close()
			repository := profiles.NewRepository(databaseHandle)
			selectedRevision := revisionID
			if selectedRevision == "" {
				revisions, err := repository.ListRevisions(command.Context(), args[0])
				if err != nil {
					return err
				}
				if len(revisions) == 0 {
					return fmt.Errorf("profile %q has no revisions", args[0])
				}
				selectedRevision = revisions[len(revisions)-1].ID
			}
			service := profiles.NewService(repository, profiles.ServiceOptions{Now: app.now})
			pointer, err := service.SetDefault(command.Context(), args[0], selectedRevision)
			if err != nil {
				return err
			}
			app.progress("default profile is now %s revision %s", pointer.ProfileName, pointer.RevisionID)
			return app.writeResult(defaultProfileResult{
				ProfileName: pointer.ProfileName,
				RevisionID:  pointer.RevisionID,
				UpdatedAt:   pointer.UpdatedAt,
			})
		},
	}
	command.Flags().StringVar(&revisionID, "revision", "", "specific revision ID")
	return command
}

func projectProfile(revision profiles.Revision) profileResult {
	return profileResult{
		RevisionID:    revision.ID,
		ProfileName:   revision.ProfileName,
		SchemaVersion: revision.SchemaVersion,
		ContentSHA256: revision.ContentSHA256,
		CreatedAt:     revision.CreatedAt,
	}
}

func decodeJSONObject(raw string) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.UseNumber()
	var result map[string]any
	if err := decoder.Decode(&result); err != nil {
		return nil, fmt.Errorf("decode JSON object: %w", err)
	}
	if result == nil {
		return nil, fmt.Errorf("configuration must be a JSON object")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("configuration contains trailing JSON data")
	}
	return result, nil
}
