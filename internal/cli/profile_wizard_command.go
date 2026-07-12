package cli

import (
	"context"
	"database/sql"
	"fmt"
	"io"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
)

type profileWizardCommitter struct {
	service       *profiles.Service
	profileName   string
	schemaVersion string
}

type profileWizardCancelledResult struct {
	Confirmed   bool `json:"confirmed"`
	ChangeCount int  `json:"changeCount"`
}

func (app *application) runProfileWizard(
	commandContext context.Context,
	input io.Reader,
	databaseHandle *sql.DB,
	name string,
	schemaVersion string,
) error {
	planner, err := newDatabaseProfilePlanner(commandContext, databaseHandle, app.now)
	if err != nil {
		return err
	}
	planner.optionResolver, err = newProfileOptionResolver(planner, profileOptionResolverOptions{
		Now: app.now, SecretResolver: secrets.NewResolver(secrets.ResolverOptions{}),
	})
	if err != nil {
		return err
	}
	repository := profiles.NewRepository(databaseHandle)
	service := profiles.NewService(repository, profiles.ServiceOptions{Now: app.now})
	result, err := (wizard.GuidedEngine{
		Planner: planner,
		IO:      newTerminalWizardIO(input, app.stderr),
		Committer: profileWizardCommitter{
			service: service, profileName: name, schemaVersion: schemaVersion,
		},
	}).Run(commandContext, map[string]any{})
	if err != nil {
		return err
	}
	if !result.Confirmed {
		return app.writeResult(profileWizardCancelledResult{
			Confirmed: false, ChangeCount: len(result.Changes),
		})
	}
	revision, err := repository.GetRevision(commandContext, result.CommitID)
	if err != nil {
		return fmt.Errorf("load guided profile revision: %w", err)
	}
	app.progress("created profile %s revision %s", revision.ProfileName, revision.ID)
	return app.writeResult(projectProfile(revision))
}

func (committer profileWizardCommitter) Commit(
	ctx context.Context,
	values map[string]any,
) (string, error) {
	revision, err := committer.service.CreateRevision(
		ctx, committer.profileName, committer.schemaVersion, values,
	)
	if err != nil {
		return "", err
	}
	return revision.ID, nil
}
