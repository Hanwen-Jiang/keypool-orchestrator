package solver

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type Supervisor struct {
	attemptID       string
	solverDirectory string
	socketPath      string
	token           []byte
	redactor        attemptbrokerRegistrar
	process         *managedProcess
	client          *http.Client
	transport       *http.Transport
	pollInterval    time.Duration
	maxPolls        int
	shutdownTimeout time.Duration

	closed    chan struct{}
	closeOnce sync.Once
	closeErr  error
}

type attemptbrokerRegistrar interface {
	AddSecret([]byte)
}

type managedProcess struct {
	command *exec.Cmd
	done    chan struct{}

	mutex sync.Mutex
	err   error
}

func Start(ctx context.Context, config Config, request StartRequest) (*Supervisor, error) {
	if !config.Enabled || !request.Selected {
		return nil, ErrDisabled
	}
	if ctx == nil || !identifier.MatchString(request.AttemptID) {
		return nil, ErrInvalidConfig
	}
	normalized, err := normalizeConfig(config)
	if err != nil {
		return nil, ErrInvalidConfig
	}
	solverDirectory, socketPath, err := prepareSolverDirectory(normalized.RunDirectory)
	if err != nil {
		return nil, ErrInvalidConfig
	}
	cleanup := func() { _ = os.RemoveAll(solverDirectory) }
	token, err := generateCapabilityToken(normalized.Random)
	if err != nil {
		cleanup()
		return nil, ErrUnavailable
	}
	wipe := func() {
		wipeBytes(token)
		cleanup()
	}
	if normalized.Redactor != nil {
		normalized.Redactor.AddSecret(token)
	}
	client, transport := newLocalHTTPClient(socketPath)
	for startAttempt := 0; startAttempt < normalized.MaxStartAttempts; startAttempt++ {
		_ = os.Remove(socketPath)
		process, startErr := launchProcess(normalized, socketPath, token)
		if startErr == nil {
			readyErr := waitForReadiness(
				ctx, process, client, token, socketPath, normalized.ReadinessTimeout,
			)
			if readyErr == nil {
				instance := &Supervisor{
					attemptID:       request.AttemptID,
					solverDirectory: solverDirectory,
					socketPath:      socketPath,
					token:           token,
					redactor:        normalized.Redactor,
					process:         process,
					client:          client,
					transport:       transport,
					pollInterval:    normalized.PollInterval,
					maxPolls:        normalized.MaxPolls,
					shutdownTimeout: normalized.ShutdownTimeout,
					closed:          make(chan struct{}),
				}
				go instance.watchContext(ctx)
				return instance, nil
			}
			_ = process.stop(normalized.ShutdownTimeout)
			if ctx.Err() != nil {
				wipe()
				transport.CloseIdleConnections()
				return nil, ctx.Err()
			}
		}
		if startAttempt+1 < normalized.MaxStartAttempts {
			timer := time.NewTimer(20 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				wipe()
				transport.CloseIdleConnections()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
	}
	wipe()
	transport.CloseIdleConnections()
	return nil, ErrUnavailable
}

func (supervisor *Supervisor) SocketPath() string {
	if supervisor == nil {
		return ""
	}
	return supervisor.socketPath
}

func (supervisor *Supervisor) Close() error {
	if supervisor == nil {
		return nil
	}
	supervisor.closeOnce.Do(func() {
		close(supervisor.closed)
		if supervisor.transport != nil {
			supervisor.transport.CloseIdleConnections()
		}
		if supervisor.process != nil {
			if err := supervisor.process.stop(supervisor.shutdownTimeout); err != nil {
				supervisor.closeErr = ErrUnavailable
			}
		}
		if err := os.RemoveAll(supervisor.solverDirectory); err != nil && supervisor.closeErr == nil {
			supervisor.closeErr = ErrUnavailable
		}
		wipeBytes(supervisor.token)
		supervisor.token = nil
	})
	return supervisor.closeErr
}

func (supervisor *Supervisor) watchContext(ctx context.Context) {
	select {
	case <-ctx.Done():
		_ = supervisor.Close()
	case <-supervisor.closed:
	}
}

func normalizeConfig(config Config) (Config, error) {
	if !filepath.IsAbs(config.ExecutablePath) || !filepath.IsAbs(config.ConfigPath) ||
		!filepath.IsAbs(config.RunDirectory) || len(config.Arguments) > 16 {
		return Config{}, ErrInvalidConfig
	}
	for _, argument := range config.Arguments {
		if argument == "" || len([]byte(argument)) > 4096 || strings.ContainsRune(argument, 0) {
			return Config{}, ErrInvalidConfig
		}
	}
	if !validExecutable(config.ExecutablePath) || !validConfigFile(config.ConfigPath) ||
		!validOwnerOnlyDirectory(config.RunDirectory) {
		return Config{}, ErrInvalidConfig
	}
	if config.ReadinessTimeout == 0 {
		config.ReadinessTimeout = 5 * time.Second
	}
	if config.ShutdownTimeout == 0 {
		config.ShutdownTimeout = 2 * time.Second
	}
	if config.PollInterval == 0 {
		config.PollInterval = 500 * time.Millisecond
	}
	if config.MaxPolls == 0 {
		config.MaxPolls = 120
	}
	if config.MaxStartAttempts == 0 {
		config.MaxStartAttempts = 1
	}
	if config.ReadinessTimeout < 20*time.Millisecond || config.ReadinessTimeout > 30*time.Second ||
		config.ShutdownTimeout < 20*time.Millisecond || config.ShutdownTimeout > 10*time.Second ||
		config.PollInterval < 5*time.Millisecond || config.PollInterval > 10*time.Second ||
		config.MaxPolls < 1 || config.MaxPolls > 600 ||
		config.MaxStartAttempts < 1 || config.MaxStartAttempts > 3 {
		return Config{}, ErrInvalidConfig
	}
	if config.Random == nil {
		config.Random = rand.Reader
	}
	config.Arguments = append([]string(nil), config.Arguments...)
	return config, nil
}

func validExecutable(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() &&
		info.Mode().Perm()&0o111 != 0
}

func validConfigFile(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() &&
		info.Mode().Perm()&0o077 == 0
}

func validOwnerOnlyDirectory(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && info.Mode()&os.ModeSymlink == 0 && info.IsDir() &&
		info.Mode().Perm() == 0o700
}

func prepareSolverDirectory(runDirectory string) (string, string, error) {
	absoluteRun, err := filepath.Abs(runDirectory)
	if err != nil {
		return "", "", err
	}
	solverDirectory := filepath.Join(absoluteRun, "local-solver")
	if info, statErr := os.Lstat(solverDirectory); statErr == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return "", "", ErrInvalidConfig
		}
		if err := os.RemoveAll(solverDirectory); err != nil {
			return "", "", err
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return "", "", statErr
	}
	if err := os.Mkdir(solverDirectory, 0o700); err != nil {
		return "", "", err
	}
	if err := os.Chmod(solverDirectory, 0o700); err != nil {
		_ = os.RemoveAll(solverDirectory)
		return "", "", err
	}
	for _, name := range []string{"home", "tmp"} {
		if err := os.Mkdir(filepath.Join(solverDirectory, name), 0o700); err != nil {
			_ = os.RemoveAll(solverDirectory)
			return "", "", err
		}
	}
	socketPath := filepath.Join(absoluteRun, filepath.FromSlash(localSolverRelativePath))
	if len([]byte(socketPath)) >= 100 {
		_ = os.RemoveAll(solverDirectory)
		return "", "", ErrInvalidConfig
	}
	relative, err := filepath.Rel(absoluteRun, socketPath)
	if err != nil || relative == ".." || filepath.IsAbs(relative) {
		_ = os.RemoveAll(solverDirectory)
		return "", "", ErrInvalidConfig
	}
	return solverDirectory, socketPath, nil
}

func launchProcess(config Config, socketPath string, token []byte) (*managedProcess, error) {
	command := exec.Command(config.ExecutablePath, config.Arguments...)
	configureProcessGroup(command)
	command.Dir = config.RunDirectory
	command.Env = []string{
		"HOME=" + filepath.Join(filepath.Dir(socketPath), "home"),
		"TMPDIR=" + filepath.Join(filepath.Dir(socketPath), "tmp"),
		"PATH=/usr/bin:/bin",
		"LANG=C",
		localSolverConfigEnvironment + "=" + config.ConfigPath,
		localSolverSocketEnvironment + "=" + socketPath,
		localSolverCapabilityEnvironment + "=" + string(token),
	}
	command.Stdin = nil
	command.Stdout = io.Discard
	command.Stderr = io.Discard
	if err := command.Start(); err != nil {
		return nil, err
	}
	process := &managedProcess{command: command, done: make(chan struct{})}
	go func() {
		err := command.Wait()
		process.mutex.Lock()
		process.err = err
		process.mutex.Unlock()
		close(process.done)
	}()
	return process, nil
}

func waitForReadiness(
	ctx context.Context,
	process *managedProcess,
	client *http.Client,
	token []byte,
	socketPath string,
	timeout time.Duration,
) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-process.done:
			return ErrUnavailable
		case <-timer.C:
			return ErrUnavailable
		case <-ticker.C:
			if !ownerOnlySocket(socketPath) {
				continue
			}
			probeContext, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			ready := probeHealth(probeContext, client, token)
			cancel()
			if ready {
				return nil
			}
		}
	}
}

func ownerOnlySocket(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && info.Mode()&os.ModeSocket != 0 && info.Mode().Perm()&0o077 == 0
}

func (process *managedProcess) stop(timeout time.Duration) error {
	if process == nil || process.command == nil || process.command.Process == nil {
		return nil
	}
	select {
	case <-process.done:
		return ignoreProcessExitError(killOwnedProcessGroup(process.command.Process))
	default:
	}
	terminateErr := terminateOwnedProcessGroup(process.command.Process)
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-process.done:
		killErr := killOwnedProcessGroup(process.command.Process)
		if terminateErr != nil && killErr != nil {
			return ErrUnavailable
		}
		return nil
	case <-timer.C:
		killErr := killOwnedProcessGroup(process.command.Process)
		<-process.done
		if terminateErr != nil && killErr != nil {
			return ErrUnavailable
		}
		return nil
	}
}

func ignoreProcessExitError(err error) error {
	if err == nil || errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	return err
}

func generateCapabilityToken(randomSource io.Reader) ([]byte, error) {
	raw := make([]byte, capabilityTokenBytes)
	if _, err := io.ReadFull(randomSource, raw); err != nil {
		wipeBytes(raw)
		return nil, fmt.Errorf("read local solver capability entropy")
	}
	encoded := make([]byte, base64.RawURLEncoding.EncodedLen(len(raw)))
	base64.RawURLEncoding.Encode(encoded, raw)
	wipeBytes(raw)
	return encoded, nil
}

func wipeBytes(value []byte) {
	for index := range value {
		value[index] = 0
	}
}
