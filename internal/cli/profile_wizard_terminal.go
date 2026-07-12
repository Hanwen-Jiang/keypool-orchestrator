package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/wizard"
	"golang.org/x/term"
)

type terminalWizardIO struct {
	reader             *bufio.Reader
	inputFile          *os.File
	writer             io.Writer
	confirmationPrompt string
}

func newTerminalWizardIO(input io.Reader, writer io.Writer) *terminalWizardIO {
	instance := &terminalWizardIO{reader: bufio.NewReader(input), writer: writer}
	if file, ok := input.(*os.File); ok {
		instance.inputFile = file
	}
	return instance
}

func (terminal *terminalWizardIO) Ask(
	_ context.Context,
	question keyconfig.Question,
	snapshot *keyconfig.OptionSnapshot,
) (any, error) {
	_, _ = fmt.Fprintf(terminal.writer, "%s [%s]\n%s\n", question.Label, question.ID, question.Help)
	options := question.Options
	if snapshot != nil {
		options = snapshot.Options
		_, _ = fmt.Fprintf(
			terminal.writer,
			"Options snapshot %s fetched %s\n",
			snapshot.RevisionSHA256,
			snapshot.FetchedAt.UTC().Format(time.RFC3339),
		)
	}
	for _, option := range options {
		_, _ = fmt.Fprintf(terminal.writer, "  %s: %s\n", option.ID, option.Name)
	}
	_, _ = fmt.Fprint(terminal.writer, "> ")
	raw, err := terminal.readAnswer(question.Secret)
	if err != nil {
		return nil, err
	}
	answer, err := parseWizardAnswer(question, raw)
	if err != nil {
		return nil, err
	}
	if err := validateDisplayedOptions(answer, question, options); err != nil {
		return nil, err
	}
	return answer, nil
}

func (terminal *terminalWizardIO) Confirm(
	_ context.Context,
	changes []keyconfig.Change,
) (bool, error) {
	encoded, err := json.MarshalIndent(changes, "", "  ")
	if err != nil {
		return false, fmt.Errorf("encode guided profile diff: %w", err)
	}
	prompt := terminal.confirmationPrompt
	if prompt == "" {
		prompt = "Persist this immutable revision? [y/N] "
	}
	_, _ = fmt.Fprintf(terminal.writer, "Profile changes:\n%s\n%s", encoded, prompt)
	answer, err := terminal.readAnswer(false)
	if err != nil {
		return false, err
	}
	switch strings.ToLower(strings.TrimSpace(answer)) {
	case "y", "yes":
		return true, nil
	default:
		return false, nil
	}
}

func (terminal *terminalWizardIO) SelectRepairMode() (wizard.RepairMode, error) {
	_, _ = fmt.Fprintln(terminal.writer, "Repair mode")
	_, _ = fmt.Fprintln(terminal.writer, "  run-only: apply only to this run")
	_, _ = fmt.Fprintln(terminal.writer, "  new-revision: create a new immutable profile revision")
	_, _ = fmt.Fprint(terminal.writer, "> ")
	answer, err := terminal.readAnswer(false)
	if err != nil {
		return "", err
	}
	switch wizard.RepairMode(strings.TrimSpace(answer)) {
	case wizard.RepairRunOnly:
		return wizard.RepairRunOnly, nil
	case wizard.RepairNewRevision:
		return wizard.RepairNewRevision, nil
	default:
		return "", fmt.Errorf("repair mode must be run-only or new-revision")
	}
}

func (terminal *terminalWizardIO) readAnswer(secret bool) (string, error) {
	if secret && terminal.inputFile != nil && term.IsTerminal(int(terminal.inputFile.Fd())) {
		encoded, err := term.ReadPassword(int(terminal.inputFile.Fd()))
		_, _ = fmt.Fprintln(terminal.writer)
		if err != nil {
			return "", fmt.Errorf("read secret answer: %w", err)
		}
		return strings.TrimSuffix(string(encoded), "\r"), nil
	}
	line, err := terminal.reader.ReadString('\n')
	if err != nil && !(err == io.EOF && line != "") {
		return "", fmt.Errorf("read wizard answer: %w", err)
	}
	return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r"), nil
}

func parseWizardAnswer(question keyconfig.Question, raw string) (any, error) {
	if raw == "" {
		if question.Required {
			return nil, fmt.Errorf("question %q requires a value", question.ID)
		}
		return "", nil
	}
	switch question.Type {
	case "", "string":
		return raw, nil
	case "boolean":
		value, err := strconv.ParseBool(raw)
		if err != nil {
			return nil, fmt.Errorf("question %q requires true or false", question.ID)
		}
		return value, nil
	case "integer":
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("question %q requires an integer", question.ID)
		}
		return value, nil
	case "number":
		value, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return nil, fmt.Errorf("question %q requires a number", question.ID)
		}
		return value, nil
	case "array":
		var values []any
		if err := json.Unmarshal([]byte(raw), &values); err != nil {
			return nil, fmt.Errorf("question %q requires a JSON array", question.ID)
		}
		return values, nil
	case "object":
		var value map[string]any
		if err := json.Unmarshal([]byte(raw), &value); err != nil || value == nil {
			return nil, fmt.Errorf("question %q requires a JSON object", question.ID)
		}
		return value, nil
	default:
		return nil, fmt.Errorf("question %q has unsupported type %q", question.ID, question.Type)
	}
}

func validateDisplayedOptions(
	answer any,
	question keyconfig.Question,
	options []keyconfig.Option,
) error {
	if len(options) == 0 || answer == nil || answer == "" {
		return nil
	}
	available := make(map[string]struct{}, len(options))
	for _, option := range options {
		available[option.ID] = struct{}{}
	}
	var selected []string
	switch typed := answer.(type) {
	case string:
		selected = []string{typed}
	case []any:
		for _, item := range typed {
			text, ok := item.(string)
			if !ok {
				return fmt.Errorf("question %q option IDs must be strings", question.ID)
			}
			selected = append(selected, text)
		}
	default:
		return fmt.Errorf("question %q option answer is invalid", question.ID)
	}
	for _, id := range selected {
		if _, exists := available[id]; !exists {
			return fmt.Errorf("question %q option %q is unavailable", question.ID, id)
		}
	}
	return nil
}
