package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
)

func TestInitCreatesRestrictedStateWithoutEchoingToken(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
		Random:        bytes.NewReader(bytes.Repeat([]byte{0x23}, 64)),
	})
	root.SetArgs([]string{"init"})
	if err := root.Execute(); err != nil {
		t.Fatalf("execute init: %v stderr=%s", err, stderr.String())
	}
	var result map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil {
		t.Fatalf("decode init result: %v output=%s", err, stdout.String())
	}
	reference, ok := result["apiTokenRef"].(string)
	if !ok {
		t.Fatalf("init result has no token reference: %#v", result)
	}
	tokenPath := readFileReference(t, reference)
	token, err := os.ReadFile(tokenPath)
	if err != nil {
		t.Fatalf("read API token: %v", err)
	}
	if len(bytes.TrimSpace(token)) < 32 {
		t.Fatalf("API token is too short")
	}
	configPath := filepath.Join(dataDirectory, "config", "system.json")
	config, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatalf("read system config: %v", err)
	}
	for _, output := range [][]byte{stdout.Bytes(), stderr.Bytes(), config} {
		if bytes.Contains(output, bytes.TrimSpace(token)) {
			t.Fatalf("API token leaked outside owner-only token file")
		}
	}
	if !bytes.Contains(config, []byte(reference)) {
		t.Fatalf("system config omitted token reference: %s", config)
	}
	for path, permission := range map[string]os.FileMode{
		dataDirectory:                           0o700,
		filepath.Join(dataDirectory, "config"):  0o700,
		filepath.Join(dataDirectory, "secrets"): 0o700,
		tokenPath:                               0o600,
		configPath:                              0o600,
	} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat %s: %v", path, err)
		}
		if info.Mode().Perm() != permission {
			t.Fatalf("%s permissions=%04o want %04o", path, info.Mode().Perm(), permission)
		}
	}

	firstToken := strings.TrimSpace(string(token))
	second := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &bytes.Buffer{},
		Stderr:        &bytes.Buffer{},
		Random:        bytes.NewReader(bytes.Repeat([]byte{0x99}, 64)),
	})
	second.SetArgs([]string{"init"})
	if err := second.Execute(); err != nil {
		t.Fatalf("repeat init: %v", err)
	}
	repeatedToken, err := os.ReadFile(tokenPath)
	if err != nil {
		t.Fatalf("read repeated API token: %v", err)
	}
	if strings.TrimSpace(string(repeatedToken)) != firstToken {
		t.Fatal("repeated init replaced the API token")
	}
}

func TestInitFixtureModeBootstrapsRunnableProfilesIdempotently(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	first := executeCLI(t, dataDirectory, "init", "--non-interactive", "--fixture")
	executeCLI(t, dataDirectory, "profile", "set-default", "fixture-github")
	second := executeCLI(t, dataDirectory, "init", "--non-interactive", "--fixture")
	var firstResult, secondResult struct {
		FixtureProfiles []string `json:"fixtureProfiles"`
	}
	if err := json.Unmarshal(first.stdout, &firstResult); err != nil {
		t.Fatalf("decode first fixture init: %v output=%s", err, first.stdout)
	}
	if err := json.Unmarshal(second.stdout, &secondResult); err != nil {
		t.Fatalf("decode repeated fixture init: %v output=%s", err, second.stdout)
	}
	wantProfiles := []string{"fixture-github", "fixture-github-production", "fixture-mail"}
	if !reflect.DeepEqual(firstResult.FixtureProfiles, wantProfiles) ||
		!reflect.DeepEqual(secondResult.FixtureProfiles, wantProfiles) {
		t.Fatalf("fixture profiles first=%v second=%v", firstResult.FixtureProfiles, secondResult.FixtureProfiles)
	}

	databaseHandle, err := database.Open(
		context.Background(),
		filepath.Join(dataDirectory, "keypool.db"),
		database.Options{},
	)
	if err != nil {
		t.Fatalf("open fixture bootstrap database: %v", err)
	}
	defer databaseHandle.Close()
	var defaultProfile string
	if err := databaseHandle.QueryRow("SELECT profile_name FROM default_profile_pointer WHERE singleton = 1").Scan(&defaultProfile); err != nil {
		t.Fatalf("load repeated fixture default: %v", err)
	}
	if defaultProfile != "fixture-github" {
		t.Fatalf("repeated fixture init replaced default profile with %q", defaultProfile)
	}
	for table, want := range map[string]int{
		"connectors":        1,
		"sites":             2,
		"profile_revisions": 3,
		"resources":         1,
	} {
		var count int
		if err := databaseHandle.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil {
			t.Fatalf("count fixture %s: %v", table, err)
		}
		if count != want {
			t.Fatalf("fixture %s count=%d want %d", table, count, want)
		}
	}
	for _, profileName := range []string{"fixture-github-production", "fixture-github"} {
		var configJSON string
		if err := databaseHandle.QueryRow(`
			SELECT config_json
			FROM profile_revisions
			WHERE profile_name = ?`, profileName,
		).Scan(&configJSON); err != nil {
			t.Fatalf("load %s fixture profile: %v", profileName, err)
		}
		var config map[string]any
		if err := json.Unmarshal([]byte(configJSON), &config); err != nil {
			t.Fatalf("decode %s fixture profile: %v", profileName, err)
		}
		githubSession, ok := config["githubSession"].(map[string]any)
		if !ok || githubSession["mode"] != "fixture" {
			t.Fatalf("%s GitHub fixture mode=%#v", profileName, githubSession["mode"])
		}
	}
	var resourceState, materialReference string
	if err := databaseHandle.QueryRow(`
		SELECT state, material_ref
		FROM resources
		WHERE id = 'fixture-github-session-bootstrap'`,
	).Scan(&resourceState, &materialReference); err != nil {
		t.Fatalf("load fixture GitHub session: %v", err)
	}
	if resourceState != "active" {
		t.Fatalf("fixture GitHub session state=%q", resourceState)
	}
	materialPath := readFileReference(t, materialReference)
	if info, err := os.Stat(materialPath); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("fixture session material mode info=%v error=%v", info, err)
	}

	for _, testCase := range []struct {
		profile  string
		protocol string
		jobType  string
	}{
		{profile: "fixture-mail", protocol: "mail-register", jobType: "site.register"},
		{profile: "fixture-github-production", protocol: "gh-session", jobType: "github.session.produce"},
		{profile: "fixture-github", protocol: "gh-session", jobType: "site.oauth.consume"},
	} {
		result := executeCLI(t, dataDirectory, "run", "--profile", testCase.profile)
		var run map[string]any
		if err := json.Unmarshal(result.stdout, &run); err != nil {
			t.Fatalf("decode %s run: %v output=%s", testCase.profile, err, result.stdout)
		}
		if run["protocol"] != testCase.protocol || run["jobType"] != testCase.jobType || run["state"] != "queued" {
			t.Fatalf("%s run=%#v", testCase.profile, run)
		}
	}

	databaseBytes, err := os.ReadFile(filepath.Join(dataDirectory, "keypool.db"))
	if err != nil {
		t.Fatalf("read fixture bootstrap database: %v", err)
	}
	allOutput := append(append([]byte(nil), first.stdout...), second.stdout...)
	allOutput = append(allOutput, first.stderr...)
	allOutput = append(allOutput, second.stderr...)
	for _, value := range []string{
		"fixture.user@recipient.invalid",
		"fixture-account-value",
		"fixture-github-password",
		"fixture-upstream-key",
		"fixture-session-material",
	} {
		if bytes.Contains(databaseBytes, []byte(value)) || bytes.Contains(allOutput, []byte(value)) {
			t.Fatalf("fixture runtime value %q leaked into SQLite or command output", value)
		}
	}
}
