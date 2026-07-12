package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	keyconfig "github.com/keypool-orchestrator/keypool-orchestrator/internal/config"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/database"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/profiles"
)

func TestProfileCreateRunsInstalledCapabilityWizardBeforePersisting(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	installGuidedProfileFixtures(t, dataDirectory)

	answers := guidedProfileAnswers(
		dataDirectory, "https://mail-address.guided.invalid/allocate", "yes",
	)
	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader(answers))
	root.SetArgs([]string{"profile", "create", "--name", "guided"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("execute guided profile create: %v stderr=%s", err, stderr.String())
	}
	var result profileResult
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil {
		t.Fatalf("decode guided profile result: %v output=%s", err, stdout.String())
	}
	if result.ProfileName != "guided" || result.RevisionID == "" {
		t.Fatalf("guided profile result=%#v", result)
	}
	if strings.Contains(stderr.String(), "GUIDED_MAIL_TOKEN") ||
		!strings.Contains(stderr.String(), "env://#") ||
		!strings.Contains(stderr.String(), "site-guided") ||
		!strings.Contains(stderr.String(), "sink-guided") {
		t.Fatalf("guided profile stderr is not a redacted live-option diff: %s", stderr.String())
	}

	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open guided profile database: %v", err)
	}
	defer databaseHandle.Close()
	snapshot, err := profiles.NewService(
		profiles.NewRepository(databaseHandle), profiles.ServiceOptions{},
	).Replay(context.Background(), result.RevisionID, "v1")
	if err != nil {
		t.Fatalf("replay guided profile: %v", err)
	}
	var config map[string]any
	if err := json.Unmarshal([]byte(snapshot.ConfigJSON), &config); err != nil {
		t.Fatalf("decode guided profile config: %v", err)
	}
	for path, want := range map[string]any{
		"protocol":                "mail-register",
		"connectors.mail-address": "mail-address-guided",
		"connectors.mail-message": "mail-message-guided",
		"mail.address.endpoint":   "https://mail-address.guided.invalid/allocate",
		"mail.address.token_ref":  "env://GUIDED_MAIL_TOKEN",
		"mail.message.endpoint":   "https://mail-message.guided.invalid/messages",
		"naming.key_template":     "guided-{site}",
		"sites.site-guided.name":  "guided-key",
		"triggers.mode":           "immediate",
	} {
		got, exists := keyconfig.Lookup(config, path)
		if !exists || got != want {
			t.Errorf("guided config %s=%#v exists=%t want %#v", path, got, exists, want)
		}
	}
	if got, exists := keyconfig.Lookup(config, "sites.selected"); !exists || !equalStringValues(got, []string{"site-guided"}) {
		t.Errorf("guided selected sites=%#v exists=%t", got, exists)
	}
	if got, exists := keyconfig.Lookup(config, "sinks.selected"); !exists || !equalStringValues(got, []string{"sink-guided"}) {
		t.Errorf("guided selected sinks=%#v exists=%t", got, exists)
	}
}

func TestProfileWizardRejectsSelectedManifestSchemaViolationBeforeCommit(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	installGuidedProfileFixtures(t, dataDirectory)

	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader(guidedProfileAnswers(dataDirectory, "not-a-url", "yes")))
	root.SetArgs([]string{"profile", "create", "--name", "guided-invalid"})
	err := root.ExecuteContext(context.Background())
	if err == nil || !strings.Contains(err.Error(), "mail.address") {
		t.Fatalf("guided schema violation error=%v stderr=%s", err, stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("guided schema violation wrote success output: %s", stdout.String())
	}
	databaseHandle, openErr := database.Open(
		context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{},
	)
	if openErr != nil {
		t.Fatalf("open invalid guided profile database: %v", openErr)
	}
	defer databaseHandle.Close()
	var count int
	if queryErr := databaseHandle.QueryRow(`
		SELECT COUNT(*) FROM profile_revisions WHERE profile_name = 'guided-invalid'`,
	).Scan(&count); queryErr != nil {
		t.Fatalf("count invalid guided revisions: %v", queryErr)
	}
	if count != 0 {
		t.Fatalf("schema-invalid guided profile committed %d revisions", count)
	}
}

func TestProfileWizardDeclineLeavesNoRevisionOrSecretOutput(t *testing.T) {
	dataDirectory := filepath.Join(t.TempDir(), "keypool")
	executeCLI(t, dataDirectory, "init")
	installGuidedProfileFixtures(t, dataDirectory)

	var stdout, stderr bytes.Buffer
	root := NewRoot(Dependencies{
		DataDirectory: dataDirectory,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	root.SetIn(strings.NewReader(guidedProfileAnswers(
		dataDirectory, "https://mail-address.guided.invalid/allocate", "no",
	)))
	root.SetArgs([]string{"profile", "create", "--name", "guided-declined"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("decline guided profile: %v stderr=%s", err, stderr.String())
	}
	var result profileWizardCancelledResult
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &result); err != nil {
		t.Fatalf("decode declined guided result: %v output=%s", err, stdout.String())
	}
	if result.Confirmed || result.ChangeCount == 0 {
		t.Fatalf("declined guided result=%#v", result)
	}
	for _, output := range []string{stdout.String(), stderr.String()} {
		if strings.Contains(output, "GUIDED_MAIL_TOKEN") {
			t.Fatalf("declined guided output leaked secret reference: %s", output)
		}
	}
	if !strings.Contains(stderr.String(), "env://#") {
		t.Fatalf("declined guided diff omitted redacted secret fingerprint: %s", stderr.String())
	}
	databaseHandle, err := database.Open(
		context.Background(), filepath.Join(dataDirectory, "keypool.db"), database.Options{},
	)
	if err != nil {
		t.Fatalf("open declined guided profile database: %v", err)
	}
	defer databaseHandle.Close()
	var count int
	if err := databaseHandle.QueryRow(`
		SELECT COUNT(*) FROM profile_revisions WHERE profile_name = 'guided-declined'`,
	).Scan(&count); err != nil {
		t.Fatalf("count declined guided revisions: %v", err)
	}
	if count != 0 {
		t.Fatalf("declined guided profile committed %d revisions", count)
	}
}

func installGuidedProfileFixtures(t *testing.T, dataDirectory string) {
	t.Helper()
	for _, fixture := range []struct {
		kind     string
		manifest string
	}{
		{kind: "mail-address", manifest: guidedConnectorManifest(
			"mail-address-guided", "mail-address", `{
			  "type":"object",
			  "required":["endpoint","token_ref"],
			  "properties":{
			    "endpoint":{"type":"string","format":"uri","x-keypool-ui":{"label":"Allocation endpoint"}},
			    "token_ref":{"type":"string","x-keypool-ui":{"label":"Allocation token","secret":true}}
			  }
		}`, []string{"/token_ref"}),
		},
		{kind: "mail-message", manifest: guidedConnectorManifest(
			"mail-message-guided", "mail-message", `{
			  "type":"object",
			  "required":["endpoint"],
			  "properties":{
			    "endpoint":{"type":"string","x-keypool-ui":{"label":"Message endpoint"}}
			  }
		}`, nil),
		},
		{kind: "sink", manifest: guidedConnectorManifest(
			"sink-guided", "sink", `{
			  "type":"object",
			  "required":["directory"],
			  "properties":{
			    "directory":{"type":"string","x-keypool-ui":{"label":"Record directory"}}
			  }
		}`, nil),
		},
	} {
		executeCLI(t, dataDirectory,
			"connector", "add", fixture.kind, "--manifest-json", fixture.manifest,
		)
	}
	executeCLI(t, dataDirectory,
		"site", "add", "https://site-guided.invalid",
		"--manifest-json", `{
		  "schemaVersion":"v1",
		  "siteId":"site-guided",
		  "version":"1.0.0",
		  "origins":{"site":"https://site-guided.invalid","api":"https://api.site-guided.invalid"},
		  "panelFamily":"new-api",
		  "registration":{"available":true},
		  "authMethods":["password","email-otp"],
		  "otp":{"required":true,"stage":"register","addressSourceCapabilities":["allocation-api"],"messageSourceCapabilities":["mail-api"],"senderDomains":[],"subjectTerms":[]},
		  "challenges":[],
		  "endpoints":{},
		  "keyOptions":{"type":"object","properties":{"name":{"type":"string","x-keypool-ui":{"label":"Key name","unsetAllowed":true}}}},
		  "probes":{"groups":false,"models":false,"balance":false,"keyHealth":false},
		  "evidence":[{"source":"generated-artifact","reference":"guided fixture"}]
		}`,
	)
}

func guidedConnectorManifest(id, kind, schema string, secretFields []string) string {
	if secretFields == nil {
		secretFields = []string{}
	}
	secretsJSON, _ := json.Marshal(secretFields)
	return `{
	  "schemaVersion":"v1",
	  "connectorId":` + quoted(id) + `,
	  "kind":` + quoted(kind) + `,
	  "version":"1.0.0",
	  "implementation":{"type":"go"},
	  "capabilities":[` + quoted(kind+".health") + `],
	  "configSchema":` + schema + `,
	  "secretFields":` + string(secretsJSON) + `,
	  "healthCheck":{"taskType":` + quoted(kind+".health") + `,"timeoutMs":5000}
	}`
}

func guidedProfileAnswers(dataDirectory, allocationEndpoint, confirmation string) string {
	return strings.Join([]string{
		"mail-register",
		"mail-address-guided",
		"mail-message-guided",
		`["site-guided"]`,
		`["sink-guided"]`,
		"immediate",
		allocationEndpoint,
		"env://GUIDED_MAIL_TOKEN",
		"https://mail-message.guided.invalid/messages",
		"guided-{site}",
		filepath.Join(dataDirectory, "guided-records"),
		"guided-key",
		confirmation,
	}, "\n") + "\n"
}

func quoted(value string) string {
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

func equalStringValues(value any, want []string) bool {
	values, ok := value.([]any)
	if !ok || len(values) != len(want) {
		return false
	}
	for index, item := range values {
		if item != want[index] {
			return false
		}
	}
	return true
}
