package pipeline

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/secrets"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/workers"
)

func TestNewRunnerGatesAutomaticCompatibilityOTPProvider(t *testing.T) {
	root := t.TempDir()
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(root, "runner.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open runner database: %v", err)
	}
	t.Cleanup(func() { _ = databaseHandle.Close() })
	fixtureRoot := t.TempDir()
	baseOptions := func() Options {
		return Options{
			Supervisor:  workers.NewSupervisor(workers.SupervisorOptions{}),
			RunRoot:     filepath.Join(root, "runs"),
			FixtureRoot: fixtureRoot,
		}
	}

	t.Run("default remains fixture only", func(t *testing.T) {
		options := baseOptions()
		options.CompatibilityWorker = workers.ProcessSpec{Command: "compatibility-worker"}
		options.SecretResolver = secrets.NewResolver(secrets.ResolverOptions{})
		runner, err := NewRunner(databaseHandle, options)
		if err != nil {
			t.Fatalf("create default runner: %v", err)
		}
		if runner.otpProvider != nil {
			t.Fatalf("default runner unexpectedly installed OTP provider %T", runner.otpProvider)
		}
		if runner.challengeProvider != nil {
			t.Fatalf("default runner unexpectedly installed challenge provider %T", runner.challengeProvider)
		}
	})

	t.Run("live challenge requires secret resolver", func(t *testing.T) {
		options := baseOptions()
		options.EnableLiveChallenge = true
		options.CompatibilityWorker = workers.ProcessSpec{Command: "compatibility-worker"}
		_, err := NewRunner(databaseHandle, options)
		if err == nil || !strings.Contains(err.Error(), "challenge providers require secret resolution") {
			t.Fatalf("live challenge runner without resolver error=%v", err)
		}
	})

	t.Run("complete live challenge dependencies install configured provider", func(t *testing.T) {
		options := baseOptions()
		options.EnableLiveChallenge = true
		options.CompatibilityWorker = workers.ProcessSpec{Command: "compatibility-worker"}
		options.SecretResolver = secrets.NewResolver(secrets.ResolverOptions{})
		runner, err := NewRunner(databaseHandle, options)
		if err != nil {
			t.Fatalf("create live challenge runner: %v", err)
		}
		if _, ok := runner.challengeProvider.(*ConfiguredChallengeProvider); !ok {
			t.Fatalf("live runner challenge provider=%T", runner.challengeProvider)
		}
	})

	t.Run("explicit challenge provider takes precedence", func(t *testing.T) {
		injected := &recordingChallengeProvider{}
		options := baseOptions()
		options.EnableLiveChallenge = true
		options.ChallengeProvider = injected
		runner, err := NewRunner(databaseHandle, options)
		if err != nil {
			t.Fatalf("create runner with explicit challenge provider: %v", err)
		}
		if runner.challengeProvider != injected {
			t.Fatalf("explicit challenge provider replaced by %T", runner.challengeProvider)
		}
	})

	t.Run("live requires secret resolver", func(t *testing.T) {
		options := baseOptions()
		options.EnableLiveOTP = true
		options.CompatibilityWorker = workers.ProcessSpec{Command: "compatibility-worker"}
		_, err := NewRunner(databaseHandle, options)
		if err == nil || !strings.Contains(err.Error(), "requires secret resolution") {
			t.Fatalf("live runner without resolver error=%v", err)
		}
	})

	t.Run("live requires compatibility process", func(t *testing.T) {
		options := baseOptions()
		options.EnableLiveOTP = true
		options.SecretResolver = secrets.NewResolver(secrets.ResolverOptions{})
		_, err := NewRunner(databaseHandle, options)
		if err == nil || !strings.Contains(err.Error(), "dependencies are required") {
			t.Fatalf("live runner without compatibility process error=%v", err)
		}
	})

	t.Run("complete live dependencies install compatibility provider", func(t *testing.T) {
		options := baseOptions()
		options.EnableLiveOTP = true
		options.CompatibilityWorker = workers.ProcessSpec{Command: "compatibility-worker"}
		options.SecretResolver = secrets.NewResolver(secrets.ResolverOptions{})
		runner, err := NewRunner(databaseHandle, options)
		if err != nil {
			t.Fatalf("create live runner: %v", err)
		}
		if provider, ok := runner.otpProvider.(*CompatibilityOTPProvider); !ok || !provider.SupportsMode("live") {
			t.Fatalf("live runner OTP provider=%T", runner.otpProvider)
		}
	})

	t.Run("explicit provider takes precedence", func(t *testing.T) {
		injected := &recordingOTPProvider{modes: map[string]bool{"live": true}}
		options := baseOptions()
		options.EnableLiveOTP = true
		options.OTPProvider = injected
		runner, err := NewRunner(databaseHandle, options)
		if err != nil {
			t.Fatalf("create runner with explicit OTP provider: %v", err)
		}
		if runner.otpProvider != injected {
			t.Fatalf("explicit OTP provider replaced by %T", runner.otpProvider)
		}
	})
}
