package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/mcp"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
)

func TestRunHelpAndServesMCPStdio(t *testing.T) {
	t.Run("help", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		if code := run([]string{"--help"}, strings.NewReader(""), &stdout, &stderr); code != 0 {
			t.Fatalf("poolmcp help exit=%d stderr=%s", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), "poolmcp") || !strings.Contains(stdout.String(), "--repository-root") {
			t.Fatalf("poolmcp help output=%q", stdout.String())
		}
	})

	t.Run("stdio", func(t *testing.T) {
		databasePath := filepath.Join(t.TempDir(), "data", "pool.db")
		repositoryRoot, err := filepath.EvalSymlinks(filepath.Join("..", ".."))
		if err != nil {
			t.Fatalf("resolve repository root: %v", err)
		}
		input := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"` + mcp.MCPProtocolVersion + `","capabilities":{},"clientInfo":{"name":"fixture","version":"1"}}}`,
			`{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}`,
			`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`,
		}, "\n") + "\n"
		var stdout, stderr bytes.Buffer
		if code := run([]string{
			"--database", databasePath,
			"--repository-root", repositoryRoot,
		}, strings.NewReader(input), &stdout, &stderr); code != 0 {
			t.Fatalf("poolmcp stdio exit=%d stderr=%s", code, stderr.String())
		}
		scanner := bufio.NewScanner(bytes.NewReader(stdout.Bytes()))
		var responses []map[string]any
		for scanner.Scan() {
			var response map[string]any
			if err := json.Unmarshal(scanner.Bytes(), &response); err != nil {
				t.Fatalf("decode poolmcp response: %v line=%s", err, scanner.Text())
			}
			responses = append(responses, response)
		}
		if err := scanner.Err(); err != nil {
			t.Fatalf("scan poolmcp output: %v", err)
		}
		if len(responses) != 2 {
			t.Fatalf("poolmcp responses=%#v", responses)
		}
		listed := responses[1]["result"].(map[string]any)["tools"].([]any)
		if len(listed) != 18 {
			t.Fatalf("poolmcp tool count=%d", len(listed))
		}
		info, err := os.Stat(databasePath)
		if err != nil {
			t.Fatalf("stat poolmcp database: %v", err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("poolmcp database mode=%04o", info.Mode().Perm())
		}
	})
}

func TestRunRequiresDatabaseAndRepositoryRoot(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run(nil, strings.NewReader(""), &stdout, &stderr); code != 2 {
		t.Fatalf("poolmcp missing flags exit=%d stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "database") || !strings.Contains(stderr.String(), "repository-root") {
		t.Fatalf("poolmcp missing flags error=%q", stderr.String())
	}
}

func TestRunConfiguresDatabaseBackedProfileOptionDiscovery(t *testing.T) {
	databasePath := filepath.Join(t.TempDir(), "data", "pool.db")
	databaseHandle, err := database.Open(context.Background(), databasePath, database.Options{})
	if err != nil {
		t.Fatalf("open poolmcp option database: %v", err)
	}
	profileService := profiles.NewService(profiles.NewRepository(databaseHandle), profiles.ServiceOptions{})
	revision, err := profileService.CreateRevision(context.Background(), "option-fixture", "v1", map[string]any{})
	if err != nil {
		_ = databaseHandle.Close()
		t.Fatalf("create poolmcp option profile: %v", err)
	}
	if _, err := databaseHandle.ExecContext(context.Background(), `
		INSERT INTO sites(id, current_version, manifest_json, created_at, updated_at)
		VALUES ('fixture-site', '1.0.0', '{}', '2026-07-11T23:00:00Z', '2026-07-11T23:00:00Z')
	`); err != nil {
		_ = databaseHandle.Close()
		t.Fatalf("seed poolmcp site option: %v", err)
	}
	if err := databaseHandle.Close(); err != nil {
		t.Fatalf("close seeded poolmcp option database: %v", err)
	}
	repositoryRoot, err := filepath.EvalSymlinks(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"` + mcp.MCPProtocolVersion + `","capabilities":{},"clientInfo":{"name":"fixture","version":"1"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"profile.discover_options","arguments":{"profileRevisionId":"` + revision.ID + `"}}}`,
	}, "\n") + "\n"
	var stdout, stderr bytes.Buffer
	if code := run([]string{
		"--database", databasePath, "--repository-root", repositoryRoot,
	}, strings.NewReader(input), &stdout, &stderr); code != 0 {
		t.Fatalf("poolmcp option discovery exit=%d stderr=%s", code, stderr.String())
	}
	scanner := bufio.NewScanner(bytes.NewReader(stdout.Bytes()))
	var responses []mcp.Response
	for scanner.Scan() {
		var response mcp.Response
		if err := json.Unmarshal(scanner.Bytes(), &response); err != nil {
			t.Fatalf("decode poolmcp option response: %v", err)
		}
		responses = append(responses, response)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan poolmcp option output: %v", err)
	}
	if len(responses) != 2 {
		t.Fatalf("poolmcp option responses=%#v", responses)
	}
	var result mcp.CallToolResult
	if err := json.Unmarshal(responses[1].Result, &result); err != nil {
		t.Fatalf("decode poolmcp option tool result: %v", err)
	}
	encoded, err := json.Marshal(result.StructuredContent.Data)
	if err != nil {
		t.Fatalf("encode poolmcp option data: %v", err)
	}
	if result.IsError || !strings.Contains(string(encoded), "registry.sites") ||
		!strings.Contains(string(encoded), "fixture-site") {
		t.Fatalf("poolmcp option discovery result=%#v", result)
	}
}
