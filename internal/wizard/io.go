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

type OptionResolver interface {
	Resolve(context.Context, string, map[string]any) (keyconfig.OptionSnapshot, error)
}

type OptionResolverFunc func(
	context.Context,
	string,
	map[string]any,
) (keyconfig.OptionSnapshot, error)

func (function OptionResolverFunc) Resolve(
	ctx context.Context,
	source string,
	values map[string]any,
) (keyconfig.OptionSnapshot, error) {
	return function(ctx, source, values)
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
