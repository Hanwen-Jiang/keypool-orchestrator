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
