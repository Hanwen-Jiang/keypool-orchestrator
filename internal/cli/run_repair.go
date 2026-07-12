package cli

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
)

func (app *application) repairPausedRun(
	ctx context.Context,
	input io.Reader,
	databaseHandle *sql.DB,
	jobService *jobs.Service,
	job jobs.Job,
	configuredMode string,
) error {
	checkpoint, err := wizard.DecodeCheckpoint(job.CheckpointJSON)
	if err != nil {
		return fmt.Errorf("load run repair checkpoint: %w", err)
	}
	repository := profiles.NewRepository(databaseHandle)
	revision, err := repository.GetRevision(ctx, job.ProfileRevisionID)
	if err != nil {
		return fmt.Errorf("load checkpoint profile revision: %w", err)
	}
	if err := validateRunRepairCheckpoint(job, revision, checkpoint); err != nil {
		return err
	}
	attempt, err := jobService.LatestAttempt(ctx, job.ID)
	if err != nil {
		return fmt.Errorf("load checkpoint run attempt: %w", err)
	}
	terminal := newTerminalWizardIO(input, app.stderr)
	mode := wizard.RepairMode(configuredMode)
	if mode == "" {
		mode, err = terminal.SelectRepairMode()
		if err != nil {
			return err
		}
	} else if mode != wizard.RepairRunOnly && mode != wizard.RepairNewRevision {
		return fmt.Errorf("--repair-mode must be run-only or new-revision")
	}
	planner, err := newDatabaseProfilePlanner(ctx, databaseHandle, app.now)
	if err != nil {
		return err
	}
	optionResolver, err := newProfileOptionResolver(planner, profileOptionResolverOptions{
		Now: app.now, SecretResolver: secrets.NewResolver(secrets.ResolverOptions{}),
	})
	if err != nil {
		return err
	}
	terminal.confirmationPrompt = "Apply this run repair? [y/N] "
	repair, err := (wizard.Repairer{
		IO: terminal,
		Refresher: wizard.OptionRefresherFunc(func(
			refreshContext context.Context,
			source string,
		) (keyconfig.OptionSnapshot, error) {
			return optionResolver.Resolve(refreshContext, source, checkpoint.RunValues)
		}),
		Profiles: profiles.NewService(repository, profiles.ServiceOptions{Now: app.now}),
	}).Repair(ctx, checkpoint, mode)
	if err != nil {
		return err
	}
	projection := &runRepairProjection{
		Mode: mode, Confirmed: repair.Confirmed, NodeID: checkpoint.NodeID,
		OptionRevisionSHA256: repair.OptionSnapshot.RevisionSHA256,
	}
	if !repair.Confirmed {
		output := projectRun(job)
		output.Repair = projection
		app.progress("run %s remains paused", job.ID)
		return app.writeResult(output)
	}
	job, _, err = jobService.ApplyCheckpointRepair(ctx, jobs.ApplyCheckpointRepairInput{
		JobID:                  job.ID,
		AttemptID:              attempt.ID,
		ExpectedCheckpointJSON: job.CheckpointJSON,
		ExpectedRunConfig:      checkpoint.RunValues,
		ProfileRevisionID:      repair.ProfileRevisionID,
		RunConfig:              repair.RunValues,
		Mode:                   string(mode),
		OptionRevisionSHA256:   repair.OptionSnapshot.RevisionSHA256,
		Stage:                  "cli.repair.resume",
		Message:                "run repaired through poolctl",
	})
	if err != nil {
		return err
	}
	output := projectRun(job)
	output.Repair = projection
	app.progress("run %s repaired and resumed at %s", job.ID, job.State)
	return app.writeResult(output)
}

func validateRunRepairCheckpoint(
	job jobs.Job,
	revision profiles.Revision,
	checkpoint wizard.Checkpoint,
) error {
	if checkpoint.ProfileRevisionID != job.ProfileRevisionID ||
		checkpoint.ProfileRevisionID != revision.ID ||
		checkpoint.ProfileName != revision.ProfileName ||
		checkpoint.SchemaVersion != revision.SchemaVersion {
		return fmt.Errorf("run repair checkpoint profile identity does not match the run")
	}
	profileValuesJSON, err := json.Marshal(checkpoint.ProfileValues)
	if err != nil {
		return fmt.Errorf("encode checkpoint profile values: %w", err)
	}
	if string(profileValuesJSON) != revision.ConfigJSON {
		return fmt.Errorf("run repair checkpoint profile content does not match the immutable revision")
	}
	var resolved map[string]any
	if err := json.Unmarshal([]byte(job.ResolvedConfigJSON), &resolved); err != nil {
		return fmt.Errorf("decode checkpoint run snapshot: %w", err)
	}
	currentRunValues, ok := resolved["config"].(map[string]any)
	if !ok {
		return fmt.Errorf("run repair checkpoint has no current run config")
	}
	currentJSON, err := json.Marshal(currentRunValues)
	if err != nil {
		return fmt.Errorf("encode current run config: %w", err)
	}
	checkpointJSON, err := json.Marshal(checkpoint.RunValues)
	if err != nil {
		return fmt.Errorf("encode checkpoint run config: %w", err)
	}
	if string(currentJSON) != string(checkpointJSON) {
		return fmt.Errorf("run repair checkpoint content does not match the current run")
	}
	return nil
}
