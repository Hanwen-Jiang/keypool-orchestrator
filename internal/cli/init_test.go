package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
