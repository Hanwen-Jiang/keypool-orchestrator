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
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/scheduler"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
	"github.com/spf13/cobra"
)

type runResult struct {
	ID                string               `json:"id"`
	State             workflow.State       `json:"state"`
	Protocol          string               `json:"protocol"`
	JobType           string               `json:"jobType"`
	ProfileRevisionID string               `json:"profileRevisionId"`
	CreatedAt         string               `json:"createdAt"`
	UpdatedAt         string               `json:"updatedAt"`
	Repair            *runRepairProjection `json:"repair,omitempty"`
}

type runRepairProjection struct {
	Mode                 wizard.RepairMode `json:"mode"`
	Confirmed            bool              `json:"confirmed"`
	NodeID               string            `json:"nodeId"`
	OptionRevisionSHA256 string            `json:"optionRevisionSha256,omitempty"`
}

func (app *application) newRunCommand() *cobra.Command {
	var profileName, revisionID, targetID, triggerKey, jobType string
	command := &cobra.Command{
		Use:   "run",
		Short: "Create an acquisition run",
		Args:  cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			if targetID != "" && strings.TrimSpace(targetID) != targetID {
				return fmt.Errorf("--target must not contain surrounding whitespace")
			}
			if jobType != "" && strings.TrimSpace(jobType) != jobType {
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
			targetID, jobType, err = resolveRunDefaults(revision.ID, config, targetID, jobType)
			if err != nil {
				return err
			}
			triggered, err := scheduler.NewTriggerService(
				databaseHandle,
				scheduler.TriggerServiceOptions{Now: app.now},
			).Trigger(command.Context(), scheduler.TriggerRequest{
				ProfileRevisionID: revision.ID,
				TargetID:          targetID,
				Protocol:          protocol,
				TriggerKey:        triggerKey,
				JobType:           jobType,
				Source:            "manual-cli",
			})
			if err != nil {
				return err
			}
			job, err := jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: app.now}).GetJob(
				command.Context(),
				triggered.JobID,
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
	command.Flags().StringVar(&jobType, "job-type", "", "worker job type; defaults to the profile schedule")
	command.AddCommand(app.newRunResumeCommand())
	return command
}

func resolveRunDefaults(
	profileRevisionID string,
	config map[string]any,
	targetID string,
	jobType string,
) (string, string, error) {
	if targetID == "" || jobType == "" {
		if rawDefaults, exists := config["run"]; exists {
			defaults, ok := rawDefaults.(map[string]any)
			if !ok {
				return "", "", fmt.Errorf("profile run defaults must be a JSON object")
			}
			if targetID == "" {
				targetID, _ = defaults["targetId"].(string)
			}
			if jobType == "" {
				jobType, _ = defaults["jobType"].(string)
			}
		}
	}
	if targetID == "" || jobType == "" {
		definitions, err := scheduler.DefinitionsFromProfile(profileRevisionID, config)
		if err == nil {
			candidates := append([]scheduler.ScheduleDefinition(nil), definitions...)
			if targetID != "" {
				candidates = filterRunDefinitions(candidates, func(definition scheduler.ScheduleDefinition) bool {
					return definition.TargetID == targetID
				})
			}
			if jobType != "" {
				candidates = filterRunDefinitions(candidates, func(definition scheduler.ScheduleDefinition) bool {
					return definition.JobType == jobType
				})
			}
			if targetID == "" && jobType == "" {
				acquisition := filterRunDefinitions(candidates, func(definition scheduler.ScheduleDefinition) bool {
					return definition.JobType != "github.session.produce"
				})
				if len(acquisition) != 0 {
					candidates = acquisition
				}
			}
			if len(candidates) == 1 {
				if targetID == "" {
					targetID = candidates[0].TargetID
				}
				if jobType == "" {
					jobType = candidates[0].JobType
				}
			} else if len(candidates) > 1 && targetID == "" {
				return "", "", fmt.Errorf("--target is required when a profile has multiple runnable targets")
			}
		}
	}
	if strings.TrimSpace(targetID) == "" || strings.TrimSpace(targetID) != targetID {
		return "", "", fmt.Errorf("--target is required and must not contain surrounding whitespace")
	}
	if jobType == "" {
		protocol, _ := config["protocol"].(string)
		switch protocol {
		case "mail-register":
			jobType = "site.register"
		case "gh-session":
			if targetID == "github-session-stock" {
				jobType = "github.session.produce"
			} else {
				jobType = "site.oauth.consume"
			}
		}
	}
	if strings.TrimSpace(jobType) == "" || strings.TrimSpace(jobType) != jobType {
		return "", "", fmt.Errorf("--job-type must not be empty or contain surrounding whitespace")
	}
	return targetID, jobType, nil
}

func filterRunDefinitions(
	definitions []scheduler.ScheduleDefinition,
	keep func(scheduler.ScheduleDefinition) bool,
) []scheduler.ScheduleDefinition {
	filtered := definitions[:0]
	for _, definition := range definitions {
		if keep(definition) {
			filtered = append(filtered, definition)
		}
	}
	return filtered
}

func (app *application) newRunResumeCommand() *cobra.Command {
	var repairMode string
	command := &cobra.Command{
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
			if job.CheckpointJSON != "" {
				if job.State != workflow.StatePaused {
					return fmt.Errorf("run %q has a checkpoint outside paused state", job.ID)
				}
				envelope, _, err := jobs.DecodeCheckpointEnvelopeCompatible(job.CheckpointJSON)
				if err != nil {
					return fmt.Errorf("load run checkpoint: %w", err)
				}
				switch envelope.Kind {
				case jobs.CheckpointKindWizardStaleOption:
					checkpoint, err := wizard.DecodeCheckpointPayload(envelope.Payload)
					if err != nil {
						return fmt.Errorf("load run repair checkpoint: %w", err)
					}
					return app.repairPausedRun(
						command.Context(), command.InOrStdin(), databaseHandle, service, job,
						checkpoint, repairMode,
					)
				case jobs.CheckpointKindWorkerManualRequired:
					checkpoint, err := jobs.DecodeWorkerManualCheckpoint(envelope)
					if err != nil {
						return fmt.Errorf("load worker manual checkpoint: %w", err)
					}
					return fmt.Errorf(
						"run %q requires worker manual action at checkpoint %q before it can resume",
						job.ID, checkpoint.ResumeCheckpoint,
					)
				default:
					return fmt.Errorf("run %q has an unsupported checkpoint kind", job.ID)
				}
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
	command.Flags().StringVar(
		&repairMode,
		"repair-mode",
		"",
		"stale-option repair mode: run-only or new-revision; prompted when omitted",
	)
	return command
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
