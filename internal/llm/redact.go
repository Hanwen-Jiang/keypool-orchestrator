package llm

import (
	"fmt"
	"strings"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
)

func redactCompletion(completion Completion, redactor secrets.Redactor) Completion {
	completion.Text = redactor.RedactString(completion.Text)
	completion.Model = redactor.RedactString(completion.Model)
	completion.FinishReason = redactor.RedactString(completion.FinishReason)
	return completion
}

func protocolStatusError(status int, body []byte, redactor secrets.Redactor) error {
	summary := strings.TrimSpace(string(body))
	if len(summary) > 512 {
		summary = summary[:512]
	}
	summary = redactor.RedactString(summary)
	if summary == "" {
		summary = "empty response body"
	}
	return fmt.Errorf("%w: HTTP %d: %s", ErrProtocol, status, summary)
}
