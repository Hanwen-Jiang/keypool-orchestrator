package wizard

import (
	"context"
	"fmt"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
)

type Engine struct {
	Questions []keyconfig.Question
	Snapshots map[string]keyconfig.OptionSnapshot
	IO        IO
	Committer Committer
}

type Result struct {
	Confirmed bool               `json:"confirmed"`
	CommitID  string             `json:"commitId,omitempty"`
	Values    map[string]any     `json:"values"`
	Changes   []keyconfig.Change `json:"changes"`
}

func (engine Engine) Run(ctx context.Context, initial map[string]any) (Result, error) {
	if engine.IO == nil {
		return Result{}, fmt.Errorf("wizard IO is required")
	}
	values, err := keyconfig.CloneValues(initial)
	if err != nil {
		return Result{}, err
	}
	seen := make(map[string]struct{}, len(engine.Questions))
	for _, question := range engine.Questions {
		if _, duplicate := seen[question.ID]; duplicate {
			return Result{}, fmt.Errorf("wizard has duplicate question %q", question.ID)
		}
		seen[question.ID] = struct{}{}
		var snapshot *keyconfig.OptionSnapshot
		if question.OptionSource != "" {
			configured, ok := engine.Snapshots[question.OptionSource]
			if !ok {
				return Result{}, fmt.Errorf("wizard question %q requires option snapshot %q", question.ID, question.OptionSource)
			}
			if err := keyconfig.ValidateOptionSnapshot(configured, question.OptionSource); err != nil {
				return Result{}, err
			}
			configured.Options = append([]keyconfig.Option(nil), configured.Options...)
			snapshot = &configured
		}
		answer, err := engine.IO.Ask(ctx, question, snapshot)
		if err != nil {
			return Result{}, fmt.Errorf("ask wizard question %q: %w", question.ID, err)
		}
		values, err = keyconfig.ApplyAnswer(values, question, answer)
		if err != nil {
			return Result{}, err
		}
		if snapshot != nil {
			if err := keyconfig.ValidateOptionSelection(values, question, *snapshot); err != nil {
				return Result{}, fmt.Errorf("validate wizard answer %q: %w", question.ID, err)
			}
		}
	}
	changes, err := keyconfig.BuildDiff(initial, values, engine.Questions, engine.Snapshots)
	if err != nil {
		return Result{}, err
	}
	confirmed, err := engine.IO.Confirm(ctx, changes)
	if err != nil {
		return Result{}, fmt.Errorf("confirm wizard changes: %w", err)
	}
	result := Result{Confirmed: confirmed, Values: values, Changes: changes}
	if !confirmed {
		return result, nil
	}
	if engine.Committer == nil {
		return Result{}, fmt.Errorf("confirmed wizard requires a committer")
	}
	commitValues, err := keyconfig.CloneValues(values)
	if err != nil {
		return Result{}, err
	}
	result.CommitID, err = engine.Committer.Commit(ctx, commitValues)
	if err != nil {
		return Result{}, fmt.Errorf("commit wizard values: %w", err)
	}
	if result.CommitID == "" {
		return Result{}, fmt.Errorf("wizard committer returned an empty commit ID")
	}
	return result, nil
}
