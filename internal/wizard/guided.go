package wizard

import (
	"context"
	"fmt"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
)

type Plan struct {
	Questions      []keyconfig.Question
	Snapshots      map[string]keyconfig.OptionSnapshot
	OptionResolver OptionResolver
}

type GuidedPlanner interface {
	Selection(context.Context) (Plan, error)
	Expand(context.Context, map[string]any) (Plan, error)
	Validate(context.Context, map[string]any) error
}

type GuidedEngine struct {
	Planner   GuidedPlanner
	IO        IO
	Committer Committer
}

func (engine GuidedEngine) Run(ctx context.Context, initial map[string]any) (Result, error) {
	if engine.Planner == nil || engine.IO == nil {
		return Result{}, fmt.Errorf("guided wizard planner and IO are required")
	}
	values, err := keyconfig.CloneValues(initial)
	if err != nil {
		return Result{}, err
	}
	seen := make(map[string]struct{})
	snapshots := make(map[string]keyconfig.OptionSnapshot)
	questions := make([]keyconfig.Question, 0)

	selection, err := engine.Planner.Selection(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("plan wizard selections: %w", err)
	}
	values, questions, err = collectPlan(
		ctx, engine.IO, values, questions, snapshots, seen, selection,
	)
	if err != nil {
		return Result{}, err
	}
	expanded, err := engine.Planner.Expand(ctx, values)
	if err != nil {
		return Result{}, fmt.Errorf("expand wizard selections: %w", err)
	}
	values, questions, err = collectPlan(
		ctx, engine.IO, values, questions, snapshots, seen, expanded,
	)
	if err != nil {
		return Result{}, err
	}
	if err := engine.Planner.Validate(ctx, values); err != nil {
		return Result{}, fmt.Errorf("validate guided profile: %w", err)
	}
	return confirmAndCommit(ctx, engine.IO, engine.Committer, initial, values, questions, snapshots)
}

func collectPlan(
	ctx context.Context,
	wizardIO IO,
	values map[string]any,
	questions []keyconfig.Question,
	snapshots map[string]keyconfig.OptionSnapshot,
	seen map[string]struct{},
	plan Plan,
) (map[string]any, []keyconfig.Question, error) {
	for source, snapshot := range plan.Snapshots {
		if _, duplicate := snapshots[source]; duplicate {
			return nil, nil, fmt.Errorf("wizard has duplicate option snapshot %q", source)
		}
		if err := keyconfig.ValidateOptionSnapshot(snapshot, source); err != nil {
			return nil, nil, err
		}
		snapshots[source] = snapshot
	}
	for _, question := range plan.Questions {
		if _, duplicate := seen[question.ID]; duplicate {
			return nil, nil, fmt.Errorf("wizard has duplicate question %q", question.ID)
		}
		seen[question.ID] = struct{}{}
		var snapshot *keyconfig.OptionSnapshot
		if question.OptionSource != "" {
			configured, ok := snapshots[question.OptionSource]
			if !ok && plan.OptionResolver != nil {
				resolverValues, err := keyconfig.CloneValues(values)
				if err != nil {
					return nil, nil, err
				}
				configured, err = plan.OptionResolver.Resolve(
					ctx, question.OptionSource, resolverValues,
				)
				if err != nil {
					return nil, nil, fmt.Errorf(
						"resolve wizard option snapshot %q: %w",
						question.OptionSource,
						err,
					)
				}
				if err := keyconfig.ValidateOptionSnapshot(configured, question.OptionSource); err != nil {
					return nil, nil, err
				}
				snapshots[question.OptionSource] = configured
				ok = true
			}
			if !ok {
				return nil, nil, fmt.Errorf(
					"wizard question %q requires option snapshot %q",
					question.ID,
					question.OptionSource,
				)
			}
			configured.Options = append([]keyconfig.Option(nil), configured.Options...)
			snapshot = &configured
		}
		answer, err := wizardIO.Ask(ctx, question, snapshot)
		if err != nil {
			return nil, nil, fmt.Errorf("ask wizard question %q: %w", question.ID, err)
		}
		values, err = keyconfig.ApplyAnswer(values, question, answer)
		if err != nil {
			return nil, nil, err
		}
		if snapshot != nil {
			if err := keyconfig.ValidateOptionSelection(values, question, *snapshot); err != nil {
				return nil, nil, fmt.Errorf("validate wizard answer %q: %w", question.ID, err)
			}
		}
		questions = append(questions, question)
	}
	return values, questions, nil
}

func confirmAndCommit(
	ctx context.Context,
	wizardIO IO,
	committer Committer,
	initial map[string]any,
	values map[string]any,
	questions []keyconfig.Question,
	snapshots map[string]keyconfig.OptionSnapshot,
) (Result, error) {
	changes, err := keyconfig.BuildDiff(initial, values, questions, snapshots)
	if err != nil {
		return Result{}, err
	}
	confirmed, err := wizardIO.Confirm(ctx, changes)
	if err != nil {
		return Result{}, fmt.Errorf("confirm wizard changes: %w", err)
	}
	result := Result{Confirmed: confirmed, Values: values, Changes: changes}
	if !confirmed {
		return result, nil
	}
	if committer == nil {
		return Result{}, fmt.Errorf("confirmed wizard requires a committer")
	}
	commitValues, err := keyconfig.CloneValues(values)
	if err != nil {
		return Result{}, err
	}
	result.CommitID, err = committer.Commit(ctx, commitValues)
	if err != nil {
		return Result{}, fmt.Errorf("commit wizard values: %w", err)
	}
	if result.CommitID == "" {
		return Result{}, fmt.Errorf("wizard committer returned an empty commit ID")
	}
	return result, nil
}
