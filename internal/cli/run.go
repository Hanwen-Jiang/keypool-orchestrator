package cli

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
	"github.com/spf13/cobra"
)

type runResult struct {
	ID                string         `json:"id"`
	State             workflow.State `json:"state"`
	Protocol          string         `json:"protocol"`
	JobType           string         `json:"jobType"`
	ProfileRevisionID string         `json:"profileRevisionId"`
	CreatedAt         string         `json:"createdAt"`
	UpdatedAt         string         `json:"updatedAt"`
}

func (app *application) newRunCommand() *cobra.Command {
	var profileName, revisionID, targetID, triggerKey, jobType string
	command := &cobra.Command{
		Use:   "run",
		Short: "Create an acquisition run",
		Args:  cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			if strings.TrimSpace(targetID) == "" || strings.TrimSpace(targetID) != targetID {
				return fmt.Errorf("--target is required and must not contain surrounding whitespace")
			}
			if strings.TrimSpace(jobType) == "" || strings.TrimSpace(jobType) != jobType {
				return fmt.Errorf("--job-type must not be empty or contain surrounding whitespace")
			}
			if triggerKey == "" {
				generated, err := app.newManualTriggerKey()
				if err != nil {
					return err
				}
				triggerKey = generated
			} else if strings.TrimSpace(triggerKey) != triggerKey || len(triggerKey) > 256 {
				return fmt.Errorf("--trigger-key must not contain surrounding whitespace or exceed 256 bytes")
			}

			databaseHandle, err := app.openDatabase(command.Context())
			if err != nil {
				return err
			}
			defer databaseHandle.Close()
			repository := profiles.NewRepository(databaseHandle)
			revision, err := selectProfileRevision(command.Context(), repository, app.now, profileName, revisionID)
			if err != nil {
				return err
			}
			config, err := decodeJSONObject(revision.ConfigJSON)
			if err != nil {
				return fmt.Errorf("decode profile revision config: %w", err)
			}
			protocol, ok := config["protocol"].(string)
			if !ok || (protocol != "gh-session" && protocol != "mail-register") {
				return fmt.Errorf("profile revision %q has no supported protocol", revision.ID)
			}
			idempotencyKey, err := workflow.JobIdempotencyKey(workflow.JobIdentity{
				ProfileRevisionID: revision.ID,
				TargetID:          targetID,
				Protocol:          protocol,
				TriggerKey:        triggerKey,
				Request:           map[string]any{"jobType": jobType},
			})
			if err != nil {
				return err
			}
			job, err := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: app.now}).CreateJob(
				command.Context(),
				jobs.CreateJobInput{
					IdempotencyKey:    idempotencyKey,
					Protocol:          protocol,
					JobType:           jobType,
					ProfileRevisionID: revision.ID,
					ResolvedConfig: map[string]any{
						"targetId": targetID,
						"config":   config,
					},
				},
			)
			if err != nil {
				return err
			}
			app.progress("queued run %s", job.ID)
			return app.writeResult(projectRun(job))
		},
	}
	command.Flags().StringVar(&profileName, "profile", "", "profile name; defaults to the selected profile")
	command.Flags().StringVar(&revisionID, "revision", "", "specific immutable profile revision")
	command.Flags().StringVar(&targetID, "target", "", "site or stock target ID")
	command.Flags().StringVar(&triggerKey, "trigger-key", "", "manual idempotency key; generated when omitted")
	command.Flags().StringVar(&jobType, "job-type", "acquire", "worker job type")
	command.AddCommand(app.newRunResumeCommand())
	return command
}

func (app *application) newRunResumeCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "resume <run-id>",
		Short: "Resume a paused acquisition run",
		Args:  cobra.ExactArgs(1),
		RunE: func(command *cobra.Command, args []string) error {
			databaseHandle, err := app.openDatabase(command.Context())
			if err != nil {
				return err
			}
			defer databaseHandle.Close()
			service := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: app.now})
			job, err := service.GetJob(command.Context(), args[0])
			if err != nil {
				return err
			}
			if job.State.Terminal() {
				return fmt.Errorf("run %q is terminal in state %s", job.ID, job.State)
			}
			if job.State == workflow.StatePaused {
				attempt, err := service.LatestAttempt(command.Context(), job.ID)
				if err != nil {
					return fmt.Errorf("load paused run attempt: %w", err)
				}
				job, _, err = service.Transition(command.Context(), jobs.TransitionInput{
					JobID:     job.ID,
					AttemptID: attempt.ID,
					Expected:  workflow.StatePaused,
					Target:    workflow.StatePreflight,
					Stage:     "cli.resume",
					Severity:  jobs.EventSeverityInfo,
					Message:   "run resumed through poolctl",
					Payload:   map[string]any{},
				})
				if err != nil {
					return err
				}
			}
			app.progress("run %s is %s", job.ID, job.State)
			return app.writeResult(projectRun(job))
		},
	}
}

func selectProfileRevision(
	ctx context.Context,
	repository *profiles.Repository,
	now func() time.Time,
	profileName string,
	revisionID string,
) (profiles.Revision, error) {
	if revisionID != "" {
		revision, err := repository.GetRevision(ctx, revisionID)
		if err != nil {
			return profiles.Revision{}, err
		}
		if profileName != "" && revision.ProfileName != profileName {
			return profiles.Revision{}, fmt.Errorf("revision %q does not belong to profile %q", revisionID, profileName)
		}
		return revision, nil
	}
	if profileName != "" {
		revisions, err := repository.ListRevisions(ctx, profileName)
		if err != nil {
			return profiles.Revision{}, err
		}
		if len(revisions) == 0 {
			return profiles.Revision{}, fmt.Errorf("profile %q has no revisions", profileName)
		}
		return revisions[len(revisions)-1], nil
	}
	service := profiles.NewService(repository, profiles.ServiceOptions{Now: now})
	pointer, err := service.Default(ctx)
	if err != nil {
		return profiles.Revision{}, fmt.Errorf("load default profile: %w", err)
	}
	return repository.GetRevision(ctx, pointer.RevisionID)
}

func (app *application) newManualTriggerKey() (string, error) {
	value := make([]byte, 16)
	if _, err := io.ReadFull(app.random, value); err != nil {
		return "", fmt.Errorf("generate manual trigger key: %w", err)
	}
	encoded := hex.EncodeToString(value)
	for index := range value {
		value[index] = 0
	}
	return "manual-" + encoded, nil
}

func projectRun(job jobs.Job) runResult {
	return runResult{
		ID:                job.ID,
		State:             job.State,
		Protocol:          job.Protocol,
		JobType:           job.JobType,
		ProfileRevisionID: job.ProfileRevisionID,
		CreatedAt:         job.CreatedAt,
		UpdatedAt:         job.UpdatedAt,
	}
}
