package wizard

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
)

func TestEnginePersistsOnlyAfterExplicitConfirmation(t *testing.T) {
	questions := []keyconfig.Question{
		{ID: "protocol", Required: true},
		{ID: "llm.api_key_ref", Secret: true, UnsetAllowed: true},
	}
	initial := map[string]any{"protocol": "mail-register"}

	declinedIO := &scriptedIO{
		answers:   map[string]any{"protocol": "gh-session", "llm.api_key_ref": "env://EXAMPLE_LLM_API_KEY"},
		confirmed: false,
	}
	declinedCommitter := &recordingCommitter{}
	declined, err := (Engine{
		Questions: questions,
		IO:        declinedIO,
		Committer: declinedCommitter,
	}).Run(context.Background(), initial)
	if err != nil {
		t.Fatalf("run declined wizard: %v", err)
	}
	if declined.Confirmed || declinedCommitter.calls != 0 {
		t.Fatalf("declined wizard persisted: result=%#v calls=%d", declined, declinedCommitter.calls)
	}
	if initial["protocol"] != "mail-register" {
		t.Fatalf("wizard mutated initial values: %#v", initial)
	}
	assertQuestionOrder(t, declinedIO.asked, "protocol", "llm.api_key_ref")
	assertNoSecretInChanges(t, declinedIO.changes, "EXAMPLE_LLM_API_KEY")

	confirmedIO := &scriptedIO{
		answers:   map[string]any{"protocol": "gh-session", "llm.api_key_ref": "env://EXAMPLE_LLM_API_KEY"},
		confirmed: true,
	}
	confirmedCommitter := &recordingCommitter{}
	confirmed, err := (Engine{
		Questions: questions,
		IO:        confirmedIO,
		Committer: confirmedCommitter,
	}).Run(context.Background(), initial)
	if err != nil {
		t.Fatalf("run confirmed wizard: %v", err)
	}
	if !confirmed.Confirmed || confirmed.CommitID != "commit-fixture" || confirmedCommitter.calls != 1 {
		t.Fatalf("confirmed wizard result=%#v calls=%d", confirmed, confirmedCommitter.calls)
	}
	if protocol, exists := keyconfig.Lookup(confirmedCommitter.values, "protocol"); !exists || protocol != "gh-session" {
		t.Fatalf("committed values=%#v", confirmedCommitter.values)
	}
	assertNoSecretInChanges(t, confirmedIO.changes, "EXAMPLE_LLM_API_KEY")
}

func TestEngineRejectsAnswerOutsideRemoteOptionSnapshot(t *testing.T) {
	question := keyconfig.Question{
		ID:           "sinks.panel_a.destination_group",
		Required:     true,
		OptionSource: "sinks.panel_a.groups",
	}
	input := &scriptedIO{
		answers:   map[string]any{question.ID: "group-missing"},
		confirmed: true,
	}
	committer := &recordingCommitter{}
	_, err := (Engine{
		Questions: []keyconfig.Question{question},
		Snapshots: map[string]keyconfig.OptionSnapshot{
			question.OptionSource: {
				Source:         question.OptionSource,
				RevisionSHA256: strings.Repeat("c", 64),
				FetchedAt:      time.Date(2026, 7, 11, 20, 30, 0, 0, time.UTC),
				Options:        []keyconfig.Option{{ID: "group-current", Name: "Current Group"}},
			},
		},
		IO:        input,
		Committer: committer,
	}).Run(context.Background(), map[string]any{})
	if err == nil {
		t.Fatal("wizard accepted an answer outside the remote option snapshot")
	}
	if input.confirmCalls != 0 || committer.calls != 0 {
		t.Fatalf("invalid remote answer reached confirmation or persistence: confirms=%d commits=%d", input.confirmCalls, committer.calls)
	}
}

func TestGuidedEngineResolvesMissingOptionsFromPriorAnswersOnce(t *testing.T) {
	const source = "sinks.panel.groups"
	now := time.Date(2026, 7, 12, 9, 30, 0, 0, time.UTC)
	resolverCalls := 0
	input := &scriptedIO{
		answers: map[string]any{
			"sinks.panel.base_url":          "https://panel.example.invalid",
			"sinks.panel.admin_key_ref":     "env://FIXTURE_PANEL_ADMIN",
			"sinks.panel.destination_group": "group-live",
			"sinks.panel.fallback_group":    "group-live",
		},
		confirmed: true,
	}
	planner := staticGuidedPlanner{expanded: Plan{
		Questions: []keyconfig.Question{
			{ID: "sinks.panel.base_url", Type: "string", Required: true},
			{ID: "sinks.panel.admin_key_ref", Type: "string", Required: true, Secret: true},
			{ID: "sinks.panel.destination_group", Type: "string", Required: true, OptionSource: source},
			{ID: "sinks.panel.fallback_group", Type: "string", Required: true, OptionSource: source},
		},
		OptionResolver: OptionResolverFunc(func(
			_ context.Context,
			requestedSource string,
			values map[string]any,
		) (keyconfig.OptionSnapshot, error) {
			resolverCalls++
			if requestedSource != source {
				t.Fatalf("resolver source=%q want %q", requestedSource, source)
			}
			for path, want := range map[string]any{
				"sinks.panel.base_url":      "https://panel.example.invalid",
				"sinks.panel.admin_key_ref": "env://FIXTURE_PANEL_ADMIN",
			} {
				got, exists := keyconfig.Lookup(values, path)
				if !exists || got != want {
					t.Fatalf("resolver values %s=%#v exists=%t want %#v", path, got, exists, want)
				}
			}
			if _, exists := keyconfig.Lookup(values, "sinks.panel.destination_group"); exists {
				t.Fatalf("resolver received future answer: %#v", values)
			}
			return keyconfig.OptionSnapshot{
				Source: source, RevisionSHA256: strings.Repeat("e", 64), FetchedAt: now,
				Options: []keyconfig.Option{{ID: "group-live", Name: "Live Group"}},
			}, nil
		}),
	}}
	committer := &recordingCommitter{}

	result, err := (GuidedEngine{
		Planner: planner, IO: input, Committer: committer,
	}).Run(context.Background(), map[string]any{})
	if err != nil {
		t.Fatalf("run guided option discovery: %v", err)
	}
	if !result.Confirmed || resolverCalls != 1 || committer.calls != 1 {
		t.Fatalf("result=%#v resolverCalls=%d commits=%d", result, resolverCalls, committer.calls)
	}
	for _, questionID := range []string{
		"sinks.panel.destination_group", "sinks.panel.fallback_group",
	} {
		snapshot, exists := input.snapshots[questionID]
		if !exists || snapshot.Source != source || len(snapshot.Options) != 1 || snapshot.Options[0].Name != "Live Group" {
			t.Fatalf("question %q snapshot=%#v exists=%t", questionID, snapshot, exists)
		}
	}
}

type staticGuidedPlanner struct {
	selection Plan
	expanded  Plan
}

func (planner staticGuidedPlanner) Selection(context.Context) (Plan, error) {
	return planner.selection, nil
}

func (planner staticGuidedPlanner) Expand(context.Context, map[string]any) (Plan, error) {
	return planner.expanded, nil
}

func (staticGuidedPlanner) Validate(context.Context, map[string]any) error {
	return nil
}

type scriptedIO struct {
	answers      map[string]any
	confirmed    bool
	asked        []string
	changes      []keyconfig.Change
	snapshots    map[string]keyconfig.OptionSnapshot
	confirmCalls int
}

func (input *scriptedIO) Ask(
	_ context.Context,
	question keyconfig.Question,
	snapshot *keyconfig.OptionSnapshot,
) (any, error) {
	input.asked = append(input.asked, question.ID)
	if snapshot != nil {
		if input.snapshots == nil {
			input.snapshots = make(map[string]keyconfig.OptionSnapshot)
		}
		input.snapshots[question.ID] = *snapshot
	}
	return input.answers[question.ID], nil
}

func (input *scriptedIO) Confirm(_ context.Context, changes []keyconfig.Change) (bool, error) {
	input.confirmCalls++
	input.changes = append([]keyconfig.Change(nil), changes...)
	return input.confirmed, nil
}

type recordingCommitter struct {
	calls  int
	values map[string]any
}

func (committer *recordingCommitter) Commit(_ context.Context, values map[string]any) (string, error) {
	committer.calls++
	encoded, _ := json.Marshal(values)
	_ = json.Unmarshal(encoded, &committer.values)
	return "commit-fixture", nil
}

func assertQuestionOrder(t *testing.T, actual []string, expected ...string) {
	t.Helper()
	if strings.Join(actual, ",") != strings.Join(expected, ",") {
		t.Fatalf("asked questions=%v want %v", actual, expected)
	}
}

func assertNoSecretInChanges(t *testing.T, changes []keyconfig.Change, forbidden string) {
	t.Helper()
	encoded, err := json.Marshal(changes)
	if err != nil {
		t.Fatalf("encode wizard changes: %v", err)
	}
	if strings.Contains(string(encoded), forbidden) {
		t.Fatalf("wizard changes leaked secret reference: %s", encoded)
	}
}
