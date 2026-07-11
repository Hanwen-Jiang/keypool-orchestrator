package wizard

import (
	"context"
	"errors"
	"fmt"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

type RepairMode string

const (
	RepairRunOnly     RepairMode = "run-only"
	RepairNewRevision RepairMode = "new-revision"
)

type Repairer struct {
	IO        IO
	Refresher OptionRefresher
	Profiles  *profiles.Service
}

type RepairResult struct {
	Mode              RepairMode               `json:"mode"`
	Confirmed         bool                     `json:"confirmed"`
	ProfileRevisionID string                   `json:"profileRevisionId"`
	RunValues         map[string]any           `json:"runValues"`
	Changes           []keyconfig.Change       `json:"changes"`
	OptionSnapshot    keyconfig.OptionSnapshot `json:"optionSnapshot"`
}

func DetectStaleRemoteOption(
	values map[string]any,
	question keyconfig.Question,
	snapshot keyconfig.OptionSnapshot,
) error {
	if question.ID == "" || question.OptionSource == "" {
		return fmt.Errorf("remote option question requires an ID and option source")
	}
	if err := keyconfig.ValidateOptionSnapshot(snapshot, question.OptionSource); err != nil {
		return err
	}
	err := keyconfig.ValidateOptionSelection(values, question, snapshot)
	if errors.Is(err, keyconfig.ErrOptionUnavailable) {
		return &workflow.TypedError{
			Category:   workflow.ErrorStaleRemoteConfig,
			Message:    "selected remote option is no longer available",
			Field:      question.ID,
			Checkpoint: question.ID,
		}
	}
	return err
}

func (repairer Repairer) Repair(
	ctx context.Context,
	checkpoint Checkpoint,
	mode RepairMode,
) (RepairResult, error) {
	if err := checkpoint.validate(); err != nil {
		return RepairResult{}, err
	}
	if mode != RepairRunOnly && mode != RepairNewRevision {
		return RepairResult{}, fmt.Errorf("unsupported repair mode %q", mode)
	}
	if repairer.IO == nil || repairer.Refresher == nil {
		return RepairResult{}, fmt.Errorf("repair IO and option refresher are required")
	}
	snapshot, err := repairer.Refresher.Refresh(ctx, checkpoint.Question.OptionSource)
	if err != nil {
		return RepairResult{}, fmt.Errorf("refresh options for %q: %w", checkpoint.NodeID, err)
	}
	if err := keyconfig.ValidateOptionSnapshot(snapshot, checkpoint.Question.OptionSource); err != nil {
		return RepairResult{}, err
	}
	answer, err := repairer.IO.Ask(ctx, checkpoint.Question, &snapshot)
	if err != nil {
		return RepairResult{}, fmt.Errorf("ask repair question %q: %w", checkpoint.NodeID, err)
	}
	runValues, err := keyconfig.ApplyAnswer(checkpoint.RunValues, checkpoint.Question, answer)
	if err != nil {
		return RepairResult{}, err
	}
	if err := keyconfig.ValidateOptionSelection(runValues, checkpoint.Question, snapshot); err != nil {
		return RepairResult{}, fmt.Errorf("validate repair answer %q: %w", checkpoint.NodeID, err)
	}
	changes, err := keyconfig.BuildDiff(
		checkpoint.RunValues,
		runValues,
		[]keyconfig.Question{checkpoint.Question},
		map[string]keyconfig.OptionSnapshot{checkpoint.Question.OptionSource: snapshot},
	)
	if err != nil {
		return RepairResult{}, err
	}
	confirmed, err := repairer.IO.Confirm(ctx, changes)
	if err != nil {
		return RepairResult{}, fmt.Errorf("confirm repair changes: %w", err)
	}
	result := RepairResult{
		Mode:              mode,
		Confirmed:         confirmed,
		ProfileRevisionID: checkpoint.ProfileRevisionID,
		RunValues:         runValues,
		Changes:           changes,
		OptionSnapshot:    snapshot,
	}
	if !confirmed || mode == RepairRunOnly {
		return result, nil
	}
	if repairer.Profiles == nil {
		return RepairResult{}, fmt.Errorf("new-revision repair requires a profile service")
	}
	profileValues, err := keyconfig.ApplyAnswer(checkpoint.ProfileValues, checkpoint.Question, answer)
	if err != nil {
		return RepairResult{}, err
	}
	revision, err := repairer.Profiles.CreateRevision(
		ctx,
		checkpoint.ProfileName,
		checkpoint.SchemaVersion,
		profileValues,
	)
	if err != nil {
		return RepairResult{}, fmt.Errorf("create repaired profile revision: %w", err)
	}
	result.ProfileRevisionID = revision.ID
	return result, nil
}
