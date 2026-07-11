package wizard

import (
	"context"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
)

type IO interface {
	Ask(context.Context, keyconfig.Question, *keyconfig.OptionSnapshot) (any, error)
	Confirm(context.Context, []keyconfig.Change) (bool, error)
}

type Committer interface {
	Commit(context.Context, map[string]any) (string, error)
}

type CommitterFunc func(context.Context, map[string]any) (string, error)

func (function CommitterFunc) Commit(ctx context.Context, values map[string]any) (string, error) {
	return function(ctx, values)
}

type OptionRefresher interface {
	Refresh(context.Context, string) (keyconfig.OptionSnapshot, error)
}

type OptionRefresherFunc func(context.Context, string) (keyconfig.OptionSnapshot, error)

func (function OptionRefresherFunc) Refresh(
	ctx context.Context,
	source string,
) (keyconfig.OptionSnapshot, error) {
	return function(ctx, source)
}
