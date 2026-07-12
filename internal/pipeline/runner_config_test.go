package pipeline

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workflow"
)

func TestRunnerReturnsTypedFailuresForUnsupportedOrUncompiledExecution(t *testing.T) {
	tests := []struct {
		name      string
		job       jobs.Job
		want      workflow.ErrorCategory
		forbidden string
	}{
		{
			name: "unsupported job type",
			job: jobs.Job{
				ID: "job-unsupported", Protocol: "mail-register", JobType: "acquire",
				ResolvedConfigJSON: `{"config":{"protocol":"mail-register"}}`,
			},
			want: workflow.ErrorUnsupportedCapability, forbidden: "acquire",
		},
		{
			name: "guided mail profile without executable adapter",
			job: jobs.Job{
				ID: "job-guided-mail", Protocol: "mail-register", JobType: "site.register",
				ResolvedConfigJSON: `{"config":{"protocol":"mail-register","mail":{"address":{"source":"allocation-api"}}}}`,
			},
			want: workflow.ErrorUnsupportedCapability, forbidden: "mailRegister",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			attempt := jobs.Attempt{ID: "attempt-fixture", JobID: test.job.ID}
			_, err := (&Runner{}).Run(context.Background(), test.job, attempt)
			var failure *workflow.TypedError
			if !errors.As(err, &failure) || failure.Category != test.want {
				t.Fatalf("runner failure=%v typed=%#v", err, failure)
			}
			if strings.Contains(failure.Message, test.forbidden) {
				t.Fatalf("typed failure reflected execution input: %#v", failure)
			}
		})
	}
}
