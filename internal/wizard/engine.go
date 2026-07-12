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
	snapshots := make(map[string]keyconfig.OptionSnapshot, len(engine.Snapshots))
	values, questions, err := collectPlan(
		ctx,
		engine.IO,
		values,
		nil,
		snapshots,
		seen,
		Plan{Questions: engine.Questions, Snapshots: engine.Snapshots},
	)
	if err != nil {
		return Result{}, err
	}
	return confirmAndCommit(ctx, engine.IO, engine.Committer, initial, values, questions, snapshots)
}
