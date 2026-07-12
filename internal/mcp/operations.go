package mcp

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type ProfileReplayer interface {
	Replay(context.Context, string, string) (profiles.Snapshot, error)
}

type OptionDiscoverer interface {
	Discover(context.Context, profiles.Snapshot) ([]keyconfig.OptionSnapshot, error)
}

type RunProjection struct {
	ID                string         `json:"id"`
	State             workflow.State `json:"state"`
	Protocol          string         `json:"protocol"`
	JobType           string         `json:"jobType"`
	ProfileRevisionID string         `json:"profileRevisionId"`
	CreatedAt         string         `json:"createdAt"`
	UpdatedAt         string         `json:"updatedAt"`
}

type RunOperator interface {
	Inspect(context.Context, string) (RunProjection, error)
	Resume(context.Context, string) (RunProjection, error)
}

func (server *Server) validateProfile(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	if server.profiles == nil {
		return ToolOutput{}, errToolDependency
	}
	var input struct {
		RevisionID          string `json:"profileRevisionId"`
		TargetSchemaVersion string `json:"targetSchemaVersion,omitempty"`
	}
	if err := decodeParams(arguments, &input); err != nil || input.RevisionID == "" {
		return ToolOutput{}, fmt.Errorf("profile.validate requires profileRevisionId")
	}
	snapshot, err := server.profiles.Replay(ctx, input.RevisionID, input.TargetSchemaVersion)
	if err != nil {
		return ToolOutput{}, err
	}
	return profileSnapshotOutput("profile.validate", snapshot, nil), nil
}

func (server *Server) discoverProfileOptions(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	if server.profiles == nil || server.options == nil {
		return ToolOutput{}, errToolDependency
	}
	var input struct {
		RevisionID string `json:"profileRevisionId"`
	}
	if err := decodeParams(arguments, &input); err != nil || input.RevisionID == "" {
		return ToolOutput{}, fmt.Errorf("profile.discover_options requires profileRevisionId")
	}
	snapshot, err := server.profiles.Replay(ctx, input.RevisionID, "")
	if err != nil {
		return ToolOutput{}, err
	}
	snapshots, err := server.options.Discover(ctx, snapshot)
	if err != nil {
		return ToolOutput{}, err
	}
	sort.Slice(snapshots, func(left, right int) bool { return snapshots[left].Source < snapshots[right].Source })
	seen := make(map[string]struct{}, len(snapshots))
	for index := range snapshots {
		if _, duplicate := seen[snapshots[index].Source]; duplicate {
			return ToolOutput{}, fmt.Errorf("duplicate option source %q", snapshots[index].Source)
		}
		if err := keyconfig.ValidateOptionSnapshot(snapshots[index], snapshots[index].Source); err != nil {
			return ToolOutput{}, err
		}
		seen[snapshots[index].Source] = struct{}{}
		sort.Slice(snapshots[index].Options, func(left, right int) bool {
			return snapshots[index].Options[left].ID < snapshots[index].Options[right].ID
		})
	}
	return profileSnapshotOutput("profile.discover_options", snapshot, snapshots), nil
}

func profileSnapshotOutput(
	toolName string,
	snapshot profiles.Snapshot,
	options []keyconfig.OptionSnapshot,
) ToolOutput {
	evidence := []Evidence{
		{Kind: "profile-revision", Name: snapshot.RevisionID, SHA256: snapshot.StoredContentSHA256},
		{Kind: "effective-profile", Name: snapshot.EffectiveSchemaVersion, SHA256: snapshot.EffectiveContentSHA256},
	}
	hashes := map[string]string{
		"stored": snapshot.StoredContentSHA256, "effective": snapshot.EffectiveContentSHA256,
	}
	for _, option := range options {
		evidence = append(evidence, Evidence{
			Kind: "option-snapshot", Name: option.Source, SHA256: option.RevisionSHA256,
		})
		hashes[option.Source] = option.RevisionSHA256
	}
	steps := make([]map[string]string, 0, len(snapshot.MigrationSteps))
	for _, step := range snapshot.MigrationSteps {
		steps = append(steps, map[string]string{"from": step.FromVersion, "to": step.ToVersion})
	}
	data := map[string]any{
		"profileRevisionId": snapshot.RevisionID, "profileName": snapshot.ProfileName,
		"storedSchemaVersion":    snapshot.StoredSchemaVersion,
		"effectiveSchemaVersion": snapshot.EffectiveSchemaVersion,
		"migrationSteps":         steps,
	}
	if options != nil {
		data["optionSnapshots"] = options
	}
	return ToolOutput{
		SchemaVersion: "v1", Tool: toolName, Evidence: evidence,
		Confidence: Confidence{Level: "validated", Basis: "immutable profile replay and content hashes"},
		Unknowns:   []string{}, Hashes: hashes, VerificationState: "validated", Data: data,
	}
}

func (server *Server) inspectRun(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	return server.executeRunOperation(ctx, "run.inspect", arguments, false)
}

func (server *Server) resumeRun(ctx context.Context, arguments json.RawMessage) (ToolOutput, error) {
	return server.executeRunOperation(ctx, "run.resume", arguments, true)
}

func (server *Server) executeRunOperation(
	ctx context.Context,
	toolName string,
	arguments json.RawMessage,
	resume bool,
) (ToolOutput, error) {
	if server.runs == nil {
		return ToolOutput{}, errToolDependency
	}
	var input struct {
		RunID string `json:"runId"`
	}
	if err := decodeParams(arguments, &input); err != nil || input.RunID == "" {
		return ToolOutput{}, fmt.Errorf("%s requires runId", toolName)
	}
	var projection RunProjection
	var err error
	if resume {
		projection, err = server.runs.Resume(ctx, input.RunID)
	} else {
		projection, err = server.runs.Inspect(ctx, input.RunID)
	}
	if err != nil {
		return ToolOutput{}, err
	}
	encoded, err := json.Marshal(projection)
	if err != nil {
		return ToolOutput{}, fmt.Errorf("encode run projection: %w", err)
	}
	digest := sha256.Sum256(encoded)
	hash := hex.EncodeToString(digest[:])
	return ToolOutput{
		SchemaVersion: "v1", Tool: toolName,
		Evidence:   []Evidence{{Kind: "run-projection", Name: projection.ID, SHA256: hash}},
		Confidence: Confidence{Level: "persisted", Basis: "fixed run projection from controller state"},
		Unknowns:   []string{}, Hashes: map[string]string{"run": hash},
		VerificationState: "not-applicable", Data: projection,
	}, nil
}

type DatabaseRunOperator struct {
	jobs *jobs.Service
}

func NewDatabaseRunOperator(databaseHandle *sql.DB, now func() time.Time) *DatabaseRunOperator {
	return &DatabaseRunOperator{jobs: jobs.NewService(databaseHandle, jobs.ServiceOptions{Now: now})}
}

func (operator *DatabaseRunOperator) Inspect(ctx context.Context, runID string) (RunProjection, error) {
	job, err := operator.jobs.GetJob(ctx, runID)
	if err != nil {
		return RunProjection{}, err
	}
	return projectRun(job), nil
}

func (operator *DatabaseRunOperator) Resume(ctx context.Context, runID string) (RunProjection, error) {
	job, err := operator.jobs.GetJob(ctx, runID)
	if err != nil {
		return RunProjection{}, err
	}
	if job.State.Terminal() {
		return RunProjection{}, fmt.Errorf("run %q is terminal", runID)
	}
	if job.CheckpointJSON != "" {
		envelope, _, err := jobs.DecodeCheckpointEnvelopeCompatible(job.CheckpointJSON)
		if err != nil {
			return RunProjection{}, fmt.Errorf("run %q has an invalid checkpoint", runID)
		}
		switch envelope.Kind {
		case jobs.CheckpointKindWizardStaleOption:
			if _, err := wizard.DecodeCheckpointPayload(envelope.Payload); err != nil {
				return RunProjection{}, fmt.Errorf("run %q has an invalid checkpoint", runID)
			}
			return RunProjection{}, fmt.Errorf("run %q requires interactive repair through poolctl", runID)
		case jobs.CheckpointKindWorkerManualRequired:
			if _, err := jobs.DecodeWorkerManualCheckpoint(envelope); err != nil {
				return RunProjection{}, fmt.Errorf("run %q has an invalid checkpoint", runID)
			}
			return RunProjection{}, fmt.Errorf("run %q requires worker manual action", runID)
		default:
			return RunProjection{}, fmt.Errorf("run %q has an unsupported checkpoint", runID)
		}
	}
	if job.State != workflow.StatePaused {
		return projectRun(job), nil
	}
	attempt, err := operator.jobs.LatestAttempt(ctx, job.ID)
	if err != nil {
		return RunProjection{}, err
	}
	job, _, err = operator.jobs.Transition(ctx, jobs.TransitionInput{
		JobID: job.ID, AttemptID: attempt.ID,
		Expected: workflow.StatePaused, Target: workflow.StatePreflight,
		Stage: "mcp.resume", Severity: jobs.EventSeverityInfo,
		Message: "run resumed through MCP operations tool", Payload: map[string]any{},
	})
	if err != nil {
		return RunProjection{}, err
	}
	return projectRun(job), nil
}

func projectRun(job jobs.Job) RunProjection {
	return RunProjection{
		ID: job.ID, State: job.State, Protocol: job.Protocol, JobType: job.JobType,
		ProfileRevisionID: job.ProfileRevisionID,
		CreatedAt:         job.CreatedAt, UpdatedAt: job.UpdatedAt,
	}
}
