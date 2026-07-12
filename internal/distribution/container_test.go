package distribution_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"
)

type composeDocument struct {
	Name     string                    `json:"name"`
	Services map[string]composeService `json:"services"`
	Volumes  map[string]map[string]any `json:"volumes"`
	Secrets  map[string]composeSecret  `json:"secrets"`
}

type composeService struct {
	Image           string                       `json:"image"`
	PullPolicy      string                       `json:"pull_policy"`
	Build           map[string]any               `json:"build"`
	User            string                       `json:"user"`
	ReadOnly        bool                         `json:"read_only"`
	Init            bool                         `json:"init"`
	Entrypoint      []string                     `json:"entrypoint"`
	Command         []string                     `json:"command"`
	DependsOn       map[string]composeDependency `json:"depends_on"`
	Restart         string                       `json:"restart"`
	NetworkMode     string                       `json:"network_mode"`
	Environment     map[string]string            `json:"environment"`
	Ports           []string                     `json:"ports"`
	Volumes         []string                     `json:"volumes"`
	Tmpfs           []string                     `json:"tmpfs"`
	Secrets         []map[string]any             `json:"secrets"`
	Healthcheck     composeHealth                `json:"healthcheck"`
	StopGracePeriod string                       `json:"stop_grace_period"`
	SecurityOpt     []string                     `json:"security_opt"`
	CapDrop         []string                     `json:"cap_drop"`
	CapAdd          []string                     `json:"cap_add"`
}

type composeDependency struct {
	Condition string `json:"condition"`
}

type composeHealth struct {
	Test        []string `json:"test"`
	Interval    string   `json:"interval"`
	Timeout     string   `json:"timeout"`
	Retries     int      `json:"retries"`
	StartPeriod string   `json:"start_period"`
}

type composeSecret struct {
	File string `json:"file"`
}

func TestContainerDefinitionsUseMultiStageNonRootRuntime(t *testing.T) {
	root := repositoryRoot(t)
	tests := []struct {
		path        string
		stages      []string
		entrypoint  string
		healthcheck string
	}{
		{
			path: "Dockerfile", stages: []string{"go-build", "node-build", "python-build", "runtime"},
			entrypoint: "container-entrypoint", healthcheck: "poolctl health",
		},
		{
			path: "workers/github-node/Dockerfile", stages: []string{"node-dependencies", "runtime"},
			entrypoint: "worker-entrypoint-github", healthcheck: "worker-entrypoint-github health",
		},
		{
			path: "workers/compatibility-python/Dockerfile", stages: []string{"python-build", "runtime"},
			entrypoint: "worker-entrypoint-compatibility", healthcheck: "worker-entrypoint-compatibility health",
		},
	}
	for _, test := range tests {
		t.Run(test.path, func(t *testing.T) {
			content := readFile(t, filepath.Join(root, filepath.FromSlash(test.path)))
			lower := strings.ToLower(content)
			for _, stage := range test.stages {
				if !strings.Contains(lower, " as "+stage) {
					t.Errorf("%s omits stage %q", test.path, stage)
				}
			}
			if !hasNonRootUser(content) {
				t.Errorf("%s does not select a non-root USER", test.path)
			}
			if !strings.Contains(content, test.entrypoint) || !strings.Contains(content, "ENTRYPOINT [") {
				t.Errorf("%s entrypoint does not use exec form %q", test.path, test.entrypoint)
			}
			if !strings.Contains(content, "HEALTHCHECK") || !strings.Contains(content, test.healthcheck) {
				t.Errorf("%s healthcheck=%q missing", test.path, test.healthcheck)
			}
			if strings.Contains(content, "COPY . .") || strings.Contains(content, "ADD . ") {
				t.Errorf("%s copies the unbounded build context", test.path)
			}
		})
	}
}

func TestControllerBuildStageIncludesEmbeddedCatalog(t *testing.T) {
	root := repositoryRoot(t)
	dockerfile := readFile(t, filepath.Join(root, "Dockerfile"))
	catalogCopy := strings.Index(dockerfile, "COPY catalog ./catalog")
	controllerBuild := strings.Index(dockerfile, "RUN CGO_ENABLED=0 go build")
	if catalogCopy < 0 || controllerBuild < 0 || catalogCopy > controllerBuild {
		t.Fatalf("controller build stage must copy the embedded catalog before go build")
	}
}

func TestControllerImageLeavesPersistentMountsToRuntime(t *testing.T) {
	root := repositoryRoot(t)
	dockerfile := readFile(t, filepath.Join(root, "Dockerfile"))
	if strings.Contains(dockerfile, "\nVOLUME ") {
		t.Fatal("controller image declares implicit volumes that create anonymous mounts for one-shot services")
	}
}

func TestComposeRunsRestrictedBundledControllerWithSecretInit(t *testing.T) {
	root := repositoryRoot(t)
	encoded := []byte(readFile(t, filepath.Join(root, "docker-compose.yml")))
	var document composeDocument
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&document); err != nil {
		t.Fatalf("parse docker-compose.yml as structured JSON/YAML: %v", err)
	}
	if document.Name != "keypool-orchestrator" || len(document.Services) != 2 {
		t.Fatalf("compose name=%q services=%v", document.Name, sortedKeys(document.Services))
	}
	service, exists := document.Services["poold"]
	if !exists {
		t.Fatalf("compose services=%v want poold", sortedKeys(document.Services))
	}
	if service.User == "" || service.User == "root" || strings.HasPrefix(service.User, "0:") ||
		!service.ReadOnly || !service.Init {
		t.Fatalf("poold runtime user=%q readOnly=%t init=%t", service.User, service.ReadOnly, service.Init)
	}
	dependency, exists := service.DependsOn["keypool-secret-init"]
	if !exists || dependency.Condition != "service_completed_successfully" {
		t.Fatalf("poold secret initialization dependency=%#v", service.DependsOn)
	}
	for _, want := range []string{
		"keypool-data:/var/lib/keypool",
		"keypool-run:/var/run/keypool",
	} {
		if !containsString(service.Volumes, want) {
			t.Errorf("poold volumes=%v missing %q", service.Volumes, want)
		}
	}
	if !containsPrefix(service.Tmpfs, "/tmp:") ||
		!containsString(service.Ports, "${KEYPOOL_BIND_ADDRESS:-127.0.0.1}:${KEYPOOL_PORT:-8080}:8080") {
		t.Fatalf("poold tmpfs=%v ports=%v", service.Tmpfs, service.Ports)
	}
	if service.Environment["KEYPOOL_GITHUB_WORKER_COMMAND"] == "" ||
		service.Environment["KEYPOOL_COMPATIBILITY_WORKER_COMMAND"] == "" {
		t.Fatalf("poold worker command discovery=%#v", service.Environment)
	}
	if _, exists := service.Environment["KEYPOOL_LOCAL_SINK_IDS"]; exists {
		t.Fatal("Compose still configures the removed startup-wide local sink allowlist")
	}
	entrypoint := readFile(t, filepath.Join(root, "scripts", "container-entrypoint.sh"))
	if strings.Contains(entrypoint, "--local-sink-") || strings.Contains(entrypoint, "KEYPOOL_LOCAL_SINK_IDS") {
		t.Fatal("container entrypoint still passes startup-wide local sink configuration")
	}
	if len(service.Healthcheck.Test) < 2 ||
		!strings.Contains(strings.Join(service.Healthcheck.Test, " "), "poolctl health") ||
		service.Healthcheck.Retries < 1 || service.StopGracePeriod == "" {
		t.Fatalf("poold health=%#v stopGrace=%q", service.Healthcheck, service.StopGracePeriod)
	}
	if !containsString(service.CapDrop, "ALL") || !containsString(service.SecurityOpt, "no-new-privileges:true") {
		t.Fatalf("poold capDrop=%v securityOpt=%v", service.CapDrop, service.SecurityOpt)
	}
	if _, exists := document.Volumes["keypool-data"]; !exists {
		t.Error("compose omits keypool-data volume")
	}
	if _, exists := document.Volumes["keypool-run"]; !exists {
		t.Error("compose omits keypool-run volume")
	}
	secret, exists := document.Secrets["keypool-api-token"]
	if !exists || secret.File == "" || len(service.Secrets) != 0 {
		t.Fatalf("compose API secret=%#v pooldSecrets=%#v", secret, service.Secrets)
	}
	initializer, exists := document.Services["keypool-secret-init"]
	if !exists {
		t.Fatal("compose omits keypool-secret-init")
	}
	if initializer.Image == "" || initializer.Image != service.Image || initializer.PullPolicy != "never" ||
		initializer.User != "0:0" || !initializer.ReadOnly || initializer.Restart != "no" {
		t.Fatalf("secret initializer image=%q pull=%q user=%q readOnly=%t restart=%q",
			initializer.Image, initializer.PullPolicy, initializer.User, initializer.ReadOnly, initializer.Restart)
	}
	if initializer.NetworkMode != "none" {
		t.Fatalf("secret initializer network mode=%q want none", initializer.NetworkMode)
	}
	if len(initializer.Volumes) != 1 ||
		!containsString(initializer.Volumes, "keypool-run:/var/run/keypool") || len(initializer.Secrets) != 1 {
		t.Fatalf("secret initializer volumes=%v secrets=%#v", initializer.Volumes, initializer.Secrets)
	}
	if !containsString(initializer.CapDrop, "ALL") ||
		!containsString(initializer.CapAdd, "CHOWN") || !containsString(initializer.CapAdd, "DAC_OVERRIDE") ||
		!containsString(initializer.CapAdd, "FOWNER") ||
		!containsString(initializer.SecurityOpt, "no-new-privileges:true") {
		t.Fatalf("secret initializer capDrop=%v capAdd=%v securityOpt=%v",
			initializer.CapDrop, initializer.CapAdd, initializer.SecurityOpt)
	}
	command := strings.Join(initializer.Command, " ")
	if !strings.Contains(command, "install -o 1000 -g 1000 -m 0400") ||
		!strings.Contains(command, "mv -f") || len(initializer.Entrypoint) < 2 {
		t.Fatalf("secret initializer entrypoint=%v command=%q", initializer.Entrypoint, command)
	}
}

func TestContainerLiveWorkerGateDefaultsOffAndMapsOnlyExactOne(t *testing.T) {
	root := repositoryRoot(t)
	encoded := []byte(readFile(t, filepath.Join(root, "docker-compose.yml")))
	var document composeDocument
	if err := json.Unmarshal(encoded, &document); err != nil {
		t.Fatalf("decode Compose live-worker gate: %v", err)
	}
	if got := document.Services["poold"].Environment["KEYPOOL_ENABLE_LIVE_WORKERS"]; got != "${KEYPOOL_ENABLE_LIVE_WORKERS:-0}" {
		t.Fatalf("Compose live-worker gate=%q", got)
	}
	for _, relative := range []string{
		"Dockerfile", "workers/github-node/Dockerfile", "workers/compatibility-python/Dockerfile",
	} {
		content := readFile(t, filepath.Join(root, filepath.FromSlash(relative)))
		if !strings.Contains(content, "KEYPOOL_ENABLE_LIVE_WORKERS=0") {
			t.Errorf("%s does not default live workers off", relative)
		}
	}

	source := readFile(t, filepath.Join(root, "scripts", "container-entrypoint.sh"))
	temporary := t.TempDir()
	capture := filepath.Join(temporary, "capture-poold.sh")
	if err := os.WriteFile(capture, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\"\n"), 0o700); err != nil {
		t.Fatalf("write container poold capture: %v", err)
	}
	script := strings.ReplaceAll(source, "/app/bin/poold", capture)
	entrypoint := filepath.Join(temporary, "container-entrypoint.sh")
	if err := os.WriteFile(entrypoint, []byte(script), 0o700); err != nil {
		t.Fatalf("write test container entrypoint: %v", err)
	}
	dataDirectory := filepath.Join(temporary, "data")
	runDirectory := filepath.Join(temporary, "run")
	if err := os.Mkdir(dataDirectory, 0o700); err != nil {
		t.Fatalf("create entrypoint data directory: %v", err)
	}
	if err := os.Mkdir(runDirectory, 0o700); err != nil {
		t.Fatalf("create entrypoint run directory: %v", err)
	}
	for _, test := range []struct {
		value string
		want  bool
	}{
		{value: "", want: false},
		{value: "0", want: false},
		{value: "true", want: false},
		{value: "01", want: false},
		{value: "1", want: true},
	} {
		t.Run("value_"+test.value, func(t *testing.T) {
			command := exec.Command("sh", entrypoint)
			command.Env = []string{
				"PATH=" + os.Getenv("PATH"),
				"KEYPOOL_DATA_DIR=" + dataDirectory,
				"KEYPOOL_RUN_DIR=" + runDirectory,
				"KEYPOOL_ENABLE_LIVE_WORKERS=" + test.value,
			}
			output, err := command.CombinedOutput()
			if err != nil {
				t.Fatalf("run container entrypoint with %q: %v output=%s", test.value, err, output)
			}
			hasFlag := strings.Contains(string(output), "--enable-live-workers\n")
			if hasFlag != test.want {
				t.Fatalf("container live-worker value=%q output=%s want flag=%t", test.value, output, test.want)
			}
		})
	}
}

func TestLiveWorkerFlagCannotAuthorizeLiveTests(t *testing.T) {
	root := repositoryRoot(t)
	command := exec.Command("make", "test-live")
	command.Dir = root
	command.Env = append(environmentWithout(
		os.Environ(), "KEYPOOL_ENABLE_LIVE_TESTS", "KEYPOOL_LIVE_TEST_RESOURCES", "KEYPOOL_ENABLE_LIVE_WORKERS",
	), "KEYPOOL_ENABLE_LIVE_WORKERS=1")
	output, err := command.CombinedOutput()
	if err == nil || !strings.Contains(string(output), "KEYPOOL_ENABLE_LIVE_TESTS=1") {
		t.Fatalf("production live-worker flag authorized live tests: error=%v output=%s", err, output)
	}
}

func TestContainerLiveWorkerGateReachesSeparateWorkers(t *testing.T) {
	root := repositoryRoot(t)
	temporary := t.TempDir()
	dockerCapture := filepath.Join(temporary, "docker")
	if err := os.WriteFile(dockerCapture, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\"\n"), 0o700); err != nil {
		t.Fatalf("write Docker argument capture: %v", err)
	}
	runRoot := filepath.Join(temporary, "runs")
	if err := os.Mkdir(runRoot, 0o700); err != nil {
		t.Fatalf("create separate worker run root: %v", err)
	}
	for _, wrapper := range []string{"worker-docker-github.sh", "worker-docker-compatibility.sh"} {
		t.Run(wrapper, func(t *testing.T) {
			entrypoint := filepath.Join(root, "scripts", wrapper)
			for _, test := range []struct {
				value string
				want  string
			}{
				{value: "", want: "KEYPOOL_ENABLE_LIVE_WORKERS=0"},
				{value: "true", want: "KEYPOOL_ENABLE_LIVE_WORKERS=0"},
				{value: "1", want: "KEYPOOL_ENABLE_LIVE_WORKERS=1"},
			} {
				t.Run("value_"+test.value, func(t *testing.T) {
					command := exec.Command("sh", entrypoint)
					command.Env = []string{
						"PATH=" + temporary + ":" + os.Getenv("PATH"),
						"KEYPOOL_RUN_ROOT=" + runRoot,
						"KEYPOOL_ENABLE_LIVE_WORKERS=" + test.value,
					}
					output, err := command.CombinedOutput()
					if err != nil {
						t.Fatalf("run separate worker wrapper with %q: %v output=%s", test.value, err, output)
					}
					if strings.Count(string(output), "KEYPOOL_ENABLE_LIVE_WORKERS=") != 1 ||
						!strings.Contains(string(output), test.want+"\n") {
						t.Fatalf("separate worker value=%q output=%s want %q", test.value, output, test.want)
					}
				})
			}
		})
	}
}

func TestWorkerEntrypointsExposeHelpAndProtocolHealth(t *testing.T) {
	root := repositoryRoot(t)
	tests := []struct {
		name   string
		script string
	}{
		{name: "github", script: "scripts/worker-entrypoint-github.sh"},
		{name: "compatibility", script: "scripts/worker-entrypoint-compatibility.sh"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(root, filepath.FromSlash(test.script))
			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("stat %s: %v", test.script, err)
			}
			if info.Mode().Perm()&0o111 == 0 {
				t.Fatalf("%s mode=%04o is not executable", test.script, info.Mode().Perm())
			}
			for _, argument := range []string{"--help", "health"} {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				command := exec.CommandContext(ctx, path, argument)
				command.Dir = root
				command.Env = append(os.Environ(), "KEYPOOL_APP_ROOT="+root)
				output, err := command.CombinedOutput()
				cancel()
				if err != nil {
					t.Fatalf("%s %s failed: %v output=%s", test.script, argument, err, output)
				}
				want := "worker"
				if argument == "health" {
					want = "healthy"
				}
				if !strings.Contains(strings.ToLower(string(output)), want) {
					t.Fatalf("%s %s output=%s want %q", test.script, argument, output, want)
				}
			}
		})
	}
}

func TestDockerWorkerWrappersAreRestrictedAndSyntacticallyValid(t *testing.T) {
	root := repositoryRoot(t)
	for _, relative := range []string{
		"scripts/container-entrypoint.sh",
		"scripts/worker-docker-github.sh",
		"scripts/worker-docker-compatibility.sh",
		"scripts/worker-entrypoint-github.sh",
		"scripts/worker-entrypoint-compatibility.sh",
	} {
		path := filepath.Join(root, filepath.FromSlash(relative))
		content := readFile(t, path)
		if !strings.HasPrefix(content, "#!/bin/sh\nset -eu\n") {
			t.Errorf("%s does not use strict POSIX shell preamble", relative)
		}
		command := exec.Command("sh", "-n", path)
		if output, err := command.CombinedOutput(); err != nil {
			t.Errorf("%s shell syntax: %v output=%s", relative, err, output)
		}
		if strings.Contains(relative, "worker-docker-") {
			for _, token := range []string{"docker run", "--rm", "-i", "--read-only", "--tmpfs", "--user", "KEYPOOL_RUN_ROOT"} {
				if !strings.Contains(content, token) {
					t.Errorf("%s omits %q", relative, token)
				}
			}
		}
	}
}

func TestGitHubWorkerLocksPlaywrightToRuntimeImage(t *testing.T) {
	root := repositoryRoot(t)
	var packageDocument struct {
		Dependencies map[string]string `json:"dependencies"`
	}
	if err := json.Unmarshal(
		[]byte(readFile(t, filepath.Join(root, "workers", "github-node", "package.json"))),
		&packageDocument,
	); err != nil {
		t.Fatalf("decode GitHub worker package.json: %v", err)
	}
	const version = "1.61.1"
	if packageDocument.Dependencies["playwright"] != version {
		t.Fatalf("playwright dependency=%q want %s", packageDocument.Dependencies["playwright"], version)
	}
	var lockDocument struct {
		Packages map[string]struct {
			Version string `json:"version"`
		} `json:"packages"`
	}
	if err := json.Unmarshal(
		[]byte(readFile(t, filepath.Join(root, "workers", "github-node", "package-lock.json"))),
		&lockDocument,
	); err != nil {
		t.Fatalf("decode GitHub worker package-lock.json: %v", err)
	}
	if lockDocument.Packages["node_modules/playwright"].Version != version {
		t.Fatalf("locked playwright=%q want %s", lockDocument.Packages["node_modules/playwright"].Version, version)
	}
	for _, dockerfile := range []string{"Dockerfile", "workers/github-node/Dockerfile"} {
		content := readFile(t, filepath.Join(root, filepath.FromSlash(dockerfile)))
		if !strings.Contains(content, "playwright:v"+version+"-noble") {
			t.Fatalf("%s does not match locked Playwright %s", dockerfile, version)
		}
	}
}

func TestDistributionPinsPatchedGoToolchain(t *testing.T) {
	root := repositoryRoot(t)
	const version = "1.26.5"

	goMod := readFile(t, filepath.Join(root, "go.mod"))
	if !strings.Contains(goMod, "\ngo "+version+"\n") {
		t.Fatalf("go.mod does not require patched Go %s", version)
	}

	dockerfile := readFile(t, filepath.Join(root, "Dockerfile"))
	if !strings.Contains(dockerfile, "FROM golang:"+version+"-bookworm AS go-build") {
		t.Fatalf("Dockerfile does not pin patched Go %s", version)
	}

	for _, relative := range []string{
		".github/workflows/ci.yml",
		".github/workflows/release.yml",
	} {
		workflow := readFile(t, filepath.Join(root, filepath.FromSlash(relative)))
		if !strings.Contains(workflow, "go-version: '"+version+"'") {
			t.Errorf("%s does not pin patched Go %s", relative, version)
		}
	}
	for _, relative := range []string{"README.md", "CONTRIBUTING.md"} {
		document := readFile(t, filepath.Join(root, relative))
		if !strings.Contains(document, "Go "+version+" or later") {
			t.Errorf("%s does not document patched Go %s or later", relative, version)
		}
	}
}

func TestDistributionPinsPatchedPythonInstaller(t *testing.T) {
	root := repositoryRoot(t)
	const requirement = "pip==26.1.2"

	for _, relative := range []string{
		"Dockerfile",
		"workers/compatibility-python/Dockerfile",
		".github/workflows/ci.yml",
		".github/workflows/release.yml",
		"CONTRIBUTING.md",
	} {
		content := readFile(t, filepath.Join(root, filepath.FromSlash(relative)))
		if !strings.Contains(content, requirement) {
			t.Errorf("%s does not pin patched Python installer %s", relative, requirement)
		}
	}
}

func TestBundledRuntimeBootstrapsPinnedPipWithoutUninstallingSystemPackage(t *testing.T) {
	root := repositoryRoot(t)
	dockerfile := readFile(t, filepath.Join(root, "Dockerfile"))

	bootstrap := "--ignore-installed 'pip==26.1.2'"
	workerInstall := "--find-links /wheelhouse keypool-compatibility-worker"
	versionCheck := "python3 -m pip --version | grep -F 'pip 26.1.2 '"
	for _, token := range []string{bootstrap, workerInstall, versionCheck} {
		if !strings.Contains(dockerfile, token) {
			t.Errorf("bundled runtime pip bootstrap omits %q", token)
		}
	}
	if strings.Index(dockerfile, bootstrap) > strings.Index(dockerfile, workerInstall) {
		t.Error("bundled runtime installs worker wheels before bootstrapping patched pip")
	}
}

func TestDistributionIncludesQuickstartDocumentationAndAutomation(t *testing.T) {
	root := repositoryRoot(t)
	requiredFiles := []string{
		".env.example",
		".github/workflows/ci.yml",
		".github/workflows/release.yml",
		"README.md",
		"SECURITY.md",
		"CONTRIBUTING.md",
		"docs/architecture/overview.md",
		"docs/config/reference.md",
		"docs/connectors/authoring.md",
		"docs/ai-slots.md",
		"docs/migration/legacy-import.md",
		"docs/operations/runbook.md",
		"docs/operations/backup.md",
		"docs/operations/restore.md",
		"docs/operations/troubleshooting.md",
		"docs/release.md",
	}
	for _, relative := range requiredFiles {
		info, err := os.Stat(filepath.Join(root, filepath.FromSlash(relative)))
		if err != nil || !info.Mode().IsRegular() {
			t.Errorf("required distribution file %s: info=%v error=%v", relative, info, err)
		}
	}

	readme := readFile(t, filepath.Join(root, "README.md"))
	for _, command := range []string{
		"docker compose up",
		"poolctl init --non-interactive --fixture",
		"poolctl run --profile fixture-mail",
		"poolctl run --profile fixture-github",
		"poolctl run resume",
	} {
		if !strings.Contains(readme, command) {
			t.Errorf("README omits quickstart command %q", command)
		}
	}
	if !strings.Contains(strings.ToLower(readme), "license") || !strings.Contains(strings.ToLower(readme), "decision") {
		t.Error("README does not preserve license selection as a publication decision")
	}
	for _, token := range []string{"guided wizard", "--config-json"} {
		if !strings.Contains(readme, token) {
			t.Errorf("README omits guided profile creation detail %q", token)
		}
	}

	makefile := readFile(t, filepath.Join(root, "Makefile"))
	for _, target := range []string{"test-race:", "dependency-audit:", "container-config:", "container-build:", "release-scan:", "test-live:"} {
		if !strings.Contains(makefile, target) {
			t.Errorf("Makefile omits %s", target)
		}
	}
	ci := readFile(t, filepath.Join(root, ".github", "workflows", "ci.yml"))
	for _, token := range []string{"fmt-check", "test-race", "test-contract", "dependency-audit", "secret-scan", "container-build", "workflow_dispatch", "KEYPOOL_ENABLE_LIVE_TESTS"} {
		if !strings.Contains(ci, token) {
			t.Errorf("CI workflow omits %q", token)
		}
	}
	release := readFile(t, filepath.Join(root, ".github", "workflows", "release.yml"))
	for _, token := range []string{"release-scan", "publication-gate.sh", "workflow_dispatch"} {
		if !strings.Contains(release, token) {
			t.Errorf("release workflow omits %q", token)
		}
	}
}

func TestContainerBuildCoversControllerAndSeparateWorkerImages(t *testing.T) {
	root := repositoryRoot(t)
	makefile := readFile(t, filepath.Join(root, "Makefile"))
	for _, token := range []string{
		"GITHUB_WORKER_IMAGE ?= keypool-orchestrator/github-worker:local",
		"COMPATIBILITY_WORKER_IMAGE ?= keypool-orchestrator/compatibility-worker:local",
		"docker compose build --no-cache",
		"--file workers/github-node/Dockerfile",
		"--file workers/compatibility-python/Dockerfile",
		"--tag \"$(GITHUB_WORKER_IMAGE)\"",
		"--tag \"$(COMPATIBILITY_WORKER_IMAGE)\"",
	} {
		if !strings.Contains(makefile, token) {
			t.Errorf("container-build does not cover distribution artifact %q", token)
		}
	}
}

func TestLiveWorkerOperatorDocumentationCoversGuardAndRuntimeBoundaries(t *testing.T) {
	root := repositoryRoot(t)
	requireDocumentationTokens(t, root, "README.md", []string{
		"--enable-live-workers",
		"KEYPOOL_ENABLE_LIVE_WORKERS=1",
		"KEYPOOL_ENABLE_LIVE_TESTS",
		"site.oauth.consume",
		"fixture-only",
	})
	requireDocumentationTokens(t, root, "docs/architecture/overview.md", []string{
		"process gate",
		"delayed OTP",
		"proxy",
		"quarantine",
	})
	requireDocumentationTokens(t, root, "docs/config/reference.md", []string{
		"--enable-live-workers",
		"KEYPOOL_ENABLE_LIVE_WORKERS",
		"enabledModes",
		"enabledTransports",
		"readinessReason",
		"mail_transport_unavailable",
		"mail-message-api",
		"mail-message-imap",
		"mail-message-pop3",
		"no live-to-fixture fallback",
	})
	requireDocumentationTokens(t, root, "docs/operations/runbook.md", []string{
		"delayed OTP",
		"enabledTransports",
		"mail-message-api",
		"proxy",
		"quarantine",
		"worker.manual-required",
		"diagnostic",
	})
	requireDocumentationTokens(t, root, "docs/operations/troubleshooting.md", []string{
		"readinessReason",
		"enabledTransports",
		"mail_transport_unavailable",
		"KEYPOOL_ENABLE_LIVE_WORKERS",
		"manual",
		"proxy",
	})
	requireDocumentationTokens(t, root, "docs/audit/completion-audit.md", []string{
		"Post-audit",
		"--enable-live-workers",
		"live API/IMAP/POP",
	})
}

func TestComposeDefaultSecretIsAnExistingInertFixture(t *testing.T) {
	root := repositoryRoot(t)
	encoded := []byte(readFile(t, filepath.Join(root, "docker-compose.yml")))
	var document composeDocument
	if err := json.Unmarshal(encoded, &document); err != nil {
		t.Fatalf("decode Compose secret fixture: %v", err)
	}
	relative := document.Secrets["keypool-api-token"].File
	if strings.Contains(relative, "${") {
		const prefix = "${KEYPOOL_API_TOKEN_FILE:-"
		if !strings.HasPrefix(relative, prefix) || !strings.HasSuffix(relative, "}") {
			t.Fatalf("unsupported Compose secret interpolation %q", relative)
		}
		relative = strings.TrimSuffix(strings.TrimPrefix(relative, prefix), "}")
	}
	path := filepath.Join(root, filepath.FromSlash(strings.TrimPrefix(relative, "./")))
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read default Compose secret %q: %v", relative, err)
	}
	if !bytes.Contains(bytes.ToLower(content), []byte("fixture")) || len(bytes.TrimSpace(content)) < 16 {
		t.Fatalf("default Compose secret is not an explicit inert fixture: %q", content)
	}
}

func repositoryRoot(t *testing.T) string {
	t.Helper()
	_, current, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve distribution test path")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(current), "..", ".."))
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(content)
}

func requireDocumentationTokens(t *testing.T, root, relative string, tokens []string) {
	t.Helper()
	content := strings.ToLower(readFile(t, filepath.Join(root, filepath.FromSlash(relative))))
	for _, token := range tokens {
		if !strings.Contains(content, strings.ToLower(token)) {
			t.Errorf("%s omits live-worker documentation %q", relative, token)
		}
	}
}

func hasNonRootUser(content string) bool {
	for _, line := range strings.Split(content, "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && strings.EqualFold(fields[0], "USER") {
			value := strings.ToLower(fields[1])
			return value != "root" && value != "0" && !strings.HasPrefix(value, "0:")
		}
	}
	return false
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func containsPrefix(values []string, want string) bool {
	for _, value := range values {
		if strings.HasPrefix(value, want) {
			return true
		}
	}
	return false
}

func environmentWithout(values []string, names ...string) []string {
	removed := make(map[string]struct{}, len(names))
	for _, name := range names {
		removed[name] = struct{}{}
	}
	result := make([]string, 0, len(values))
	for _, value := range values {
		name, _, found := strings.Cut(value, "=")
		if !found {
			continue
		}
		if _, drop := removed[name]; !drop {
			result = append(result, value)
		}
	}
	return result
}

func sortedKeys[V any](values map[string]V) []string {
	result := make([]string, 0, len(values))
	for key := range values {
		result = append(result, key)
	}
	sort.Strings(result)
	return result
}
