package solver

import (
	"errors"
	"io"
	"regexp"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/attemptbroker"
)

const (
	localSolverConfigEnvironment     = "KEYPOOL_LOCAL_SOLVER_CONFIG"
	localSolverSocketEnvironment     = "KEYPOOL_LOCAL_SOLVER_SOCKET"
	localSolverCapabilityEnvironment = "KEYPOOL_LOCAL_SOLVER_CAPABILITY"
	localSolverRelativePath          = "local-solver/service.sock"
	maxLocalFrameBytes               = 16 * 1024
	capabilityTokenBytes             = 32
)

var (
	ErrDisabled      = errors.New("local solver is not enabled for this attempt")
	ErrInvalidConfig = errors.New("local solver configuration is invalid")
	ErrUnavailable   = errors.New("local solver is unavailable")
	identifier       = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
)

type Config struct {
	Enabled          bool
	ExecutablePath   string
	Arguments        []string
	ConfigPath       string
	RunDirectory     string
	ReadinessTimeout time.Duration
	ShutdownTimeout  time.Duration
	PollInterval     time.Duration
	MaxPolls         int
	MaxStartAttempts int
	Random           io.Reader
	Redactor         attemptbroker.SecretRegistrar
}

type StartRequest struct {
	Selected  bool
	AttemptID string
}

type ProxyLease struct {
	LeaseID    string
	ResourceID string
	URL        []byte
	ExpiresAt  time.Time
}

type SolveRequest struct {
	IdentityRef string
	Purpose     string
	Challenge   attemptbroker.Challenge
	Proxy       *ProxyLease
}
