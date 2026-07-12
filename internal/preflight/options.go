package preflight

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type OptionDiscoverer interface {
	Discover(context.Context, profiles.Snapshot) ([]keyconfig.OptionSnapshot, error)
}

type OptionValidator struct {
	database   *sql.DB
	profiles   *profiles.Repository
	discoverer OptionDiscoverer
}

func NewOptionValidator(
	databaseHandle *sql.DB,
	discoverer OptionDiscoverer,
) (*OptionValidator, error) {
	if databaseHandle == nil || discoverer == nil {
		return nil, fmt.Errorf("preflight option database and discoverer are required")
	}
	return &OptionValidator{
		database: databaseHandle, profiles: profiles.NewRepository(databaseHandle),
		discoverer: discoverer,
	}, nil
}

func (validator *OptionValidator) Check(
	ctx context.Context,
	job jobs.Job,
) (*wizard.Checkpoint, error) {
	if validator == nil || validator.database == nil || validator.discoverer == nil {
		return nil, fmt.Errorf("preflight option validator is not configured")
	}
	var resolved map[string]any
	if err := json.Unmarshal([]byte(job.ResolvedConfigJSON), &resolved); err != nil || resolved == nil {
		return nil, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig,
			Message:  "run snapshot is invalid",
			Field:    "run",
		}
	}
	runValues, ok := resolved["config"].(map[string]any)
	if !ok {
		return nil, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig,
			Message:  "run config snapshot is missing",
			Field:    "config",
		}
	}
	revision, err := validator.profiles.GetRevision(ctx, job.ProfileRevisionID)
	if err != nil {
		return nil, err
	}
	var profileValues map[string]any
	if err := json.Unmarshal([]byte(revision.ConfigJSON), &profileValues); err != nil || profileValues == nil {
		return nil, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig,
			Message:  "profile revision config is invalid",
			Field:    "profile",
		}
	}
	questions, err := validator.remoteQuestions(ctx, runValues)
	if err != nil {
		return nil, err
	}
	selectedQuestions := make([]keyconfig.Question, 0, len(questions))
	for _, question := range questions {
		if _, exists := keyconfig.Lookup(runValues, question.ID); exists {
			selectedQuestions = append(selectedQuestions, question)
		}
	}
	if len(selectedQuestions) == 0 {
		return nil, nil
	}
	runConfigJSON, err := json.Marshal(runValues)
	if err != nil {
		return nil, fmt.Errorf("encode preflight run config: %w", err)
	}
	snapshots, err := validator.discoverer.Discover(ctx, profiles.Snapshot{
		RevisionID:             revision.ID,
		ProfileName:            revision.ProfileName,
		StoredSchemaVersion:    revision.SchemaVersion,
		StoredContentSHA256:    revision.ContentSHA256,
		EffectiveSchemaVersion: revision.SchemaVersion,
		EffectiveContentSHA256: revision.ContentSHA256,
		ConfigJSON:             string(runConfigJSON),
	})
	if err != nil {
		return nil, err
	}
	bySource := make(map[string]keyconfig.OptionSnapshot, len(snapshots))
	for _, snapshot := range snapshots {
		if _, duplicate := bySource[snapshot.Source]; duplicate {
			return nil, fmt.Errorf("preflight option discovery returned duplicate source %q", snapshot.Source)
		}
		if err := keyconfig.ValidateOptionSnapshot(snapshot, snapshot.Source); err != nil {
			return nil, err
		}
		bySource[snapshot.Source] = snapshot
	}
	for _, question := range selectedQuestions {
		snapshot, exists := bySource[question.OptionSource]
		if !exists {
			return nil, &workflow.TypedError{
				Category: workflow.ErrorUnsupportedCapability,
				Message:  "installed adapter does not support preflight option discovery",
				Field:    question.ID,
			}
		}
		failure := wizard.DetectStaleRemoteOption(runValues, question, snapshot)
		if failure == nil {
			continue
		}
		var typed *workflow.TypedError
		if !errors.As(failure, &typed) || typed.Category != workflow.ErrorStaleRemoteConfig {
			return nil, failure
		}
		snapshot.Options = append([]keyconfig.Option(nil), snapshot.Options...)
		checkpoint := &wizard.Checkpoint{
			Category: typed.Category, NodeID: typed.Checkpoint, Question: question,
			ProfileName: revision.ProfileName, ProfileRevisionID: revision.ID,
			SchemaVersion: revision.SchemaVersion, ProfileValues: profileValues,
			RunValues: runValues, OptionSnapshot: snapshot,
		}
		if err := checkpoint.Validate(); err != nil {
			return nil, err
		}
		return checkpoint, nil
	}
	return nil, nil
}

func (validator *OptionValidator) remoteQuestions(
	ctx context.Context,
	values map[string]any,
) ([]keyconfig.Question, error) {
	contributions := make([]keyconfig.Contribution, 0)
	sinkIDs, err := selectedIDs(values, "sinks.selected")
	if err != nil {
		return nil, err
	}
	for _, id := range sinkIDs {
		manifest, err := validator.connectorManifest(ctx, id, "sink")
		if err != nil {
			return nil, err
		}
		contribution, err := keyconfig.ContributionFromConnector(
			"sinks."+keyconfig.ProfileInstanceKey(id), manifest,
		)
		if err != nil {
			return nil, fmt.Errorf("load preflight sink %q contribution: %w", id, err)
		}
		contributions = append(contributions, contribution)
	}
	siteIDs, err := selectedIDs(values, "sites.selected")
	if err != nil {
		return nil, err
	}
	for _, id := range siteIDs {
		manifest, err := validator.siteManifest(ctx, id)
		if err != nil {
			return nil, err
		}
		contribution, err := keyconfig.ContributionFromSite(
			"sites."+keyconfig.ProfileInstanceKey(id), manifest,
		)
		if err != nil {
			return nil, fmt.Errorf("load preflight site %q contribution: %w", id, err)
		}
		contributions = append(contributions, contribution)
	}
	questions, err := keyconfig.GenerateQuestions(contributions)
	if err != nil {
		return nil, err
	}
	remote := questions[:0]
	for _, question := range questions {
		if question.OptionSource != "" {
			remote = append(remote, question)
		}
	}
	return remote, nil
}

func (validator *OptionValidator) connectorManifest(
	ctx context.Context,
	id string,
	kind string,
) (map[string]any, error) {
	var encoded string
	if err := validator.database.QueryRowContext(ctx, `
		SELECT manifest_json FROM connectors WHERE id = ? AND kind = ?`, id, kind,
	).Scan(&encoded); err != nil {
		return nil, fmt.Errorf("load selected %s connector %q: %w", kind, id, err)
	}
	return decodeManifest(encoded, "connector", id)
}

func (validator *OptionValidator) siteManifest(
	ctx context.Context,
	id string,
) (map[string]any, error) {
	var encoded string
	if err := validator.database.QueryRowContext(ctx, `
		SELECT manifest_json FROM sites WHERE id = ?`, id,
	).Scan(&encoded); err != nil {
		return nil, fmt.Errorf("load selected site %q: %w", id, err)
	}
	return decodeManifest(encoded, "site", id)
}

func decodeManifest(encoded, kind, id string) (map[string]any, error) {
	var manifest map[string]any
	if err := json.Unmarshal([]byte(encoded), &manifest); err != nil || manifest == nil {
		return nil, fmt.Errorf("decode selected %s %q manifest", kind, id)
	}
	return manifest, nil
}

func selectedIDs(values map[string]any, path string) ([]string, error) {
	configured, exists := keyconfig.Lookup(values, path)
	if !exists {
		return nil, nil
	}
	raw, ok := configured.([]any)
	if !ok {
		return nil, &workflow.TypedError{
			Category: workflow.ErrorInvalidConfig,
			Message:  "selected option IDs must be an array",
			Field:    path,
		}
	}
	result := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, item := range raw {
		id, ok := item.(string)
		if !ok || id == "" {
			return nil, &workflow.TypedError{
				Category: workflow.ErrorInvalidConfig,
				Message:  "selected option ID is invalid",
				Field:    path,
			}
		}
		if _, duplicate := seen[id]; duplicate {
			return nil, &workflow.TypedError{
				Category: workflow.ErrorInvalidConfig,
				Message:  "selected option IDs contain a duplicate",
				Field:    path,
			}
		}
		seen[id] = struct{}{}
		result = append(result, id)
	}
	return result, nil
}
