package contracts

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
)

var schemaNames = []string{
	"worker-manifest",
	"job-request",
	"job-event",
	"job-result",
	"connector-manifest",
	"site-manifest",
	"upstream-credential",
	"sink-delivery",
}

func repositoryRoot(t *testing.T) string {
	t.Helper()
	_, currentFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve schema test path")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(currentFile), "..", ".."))
}

func TestV1SchemaInventory(t *testing.T) {
	root := repositoryRoot(t)
	for _, name := range schemaNames {
		t.Run(name, func(t *testing.T) {
			paths := []string{
				filepath.Join(root, "contracts", "schemas", "v1", name+".schema.json"),
				filepath.Join(root, "contracts", "examples", "v1", "valid", name+".json"),
				filepath.Join(root, "contracts", "examples", "v1", "invalid", name+".json"),
			}
			for _, path := range paths {
				if _, err := os.Stat(path); err != nil {
					t.Fatalf("required v1 contract file %s: %v", path, err)
				}
			}
		})
	}
}

func compileSchema(t *testing.T, name string) *jsonschema.Schema {
	t.Helper()
	path := filepath.Join(repositoryRoot(t), "contracts", "schemas", "v1", name+".schema.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read schema %s: %v", path, err)
	}
	var document any
	if err := json.Unmarshal(data, &document); err != nil {
		t.Fatalf("decode schema %s: %v", path, err)
	}
	location := "https://schemas.keypool-orchestrator.invalid/v1/" + name + ".schema.json"
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	if err := compiler.AddResource(location, document); err != nil {
		t.Fatalf("add schema resource %s: %v", name, err)
	}
	schema, err := compiler.Compile(location)
	if err != nil {
		t.Fatalf("compile schema %s: %v", name, err)
	}
	return schema
}

func readExample(t *testing.T, kind, name string) any {
	t.Helper()
	path := filepath.Join(repositoryRoot(t), "contracts", "examples", "v1", kind, name+".json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s example %s: %v", kind, path, err)
	}
	var document any
	if err := json.Unmarshal(data, &document); err != nil {
		t.Fatalf("decode %s example %s: %v", kind, path, err)
	}
	return document
}

func TestV1SchemaExamples(t *testing.T) {
	for _, name := range schemaNames {
		t.Run(name, func(t *testing.T) {
			schema := compileSchema(t, name)
			if err := schema.Validate(readExample(t, "valid", name)); err != nil {
				t.Fatalf("valid example rejected: %v", err)
			}
			if err := schema.Validate(readExample(t, "invalid", name)); err == nil {
				t.Fatal("invalid example accepted")
			}
		})
	}
}

func TestWorkerManifestRequiresNonEmptyUniqueCapabilityModes(t *testing.T) {
	schema := compileSchema(t, "worker-manifest")
	base := readExample(t, "valid", "worker-manifest").(map[string]any)
	capability := base["capabilities"].([]any)[0].(map[string]any)

	delete(capability, "modes")
	if err := schema.Validate(base); err == nil {
		t.Fatal("worker capability without modes accepted")
	}

	capability["modes"] = []any{}
	if err := schema.Validate(base); err == nil {
		t.Fatal("worker capability with no modes accepted")
	}

	capability["modes"] = []any{"fixture", "fixture"}
	if err := schema.Validate(base); err == nil {
		t.Fatal("worker capability with duplicate modes accepted")
	}
}

func TestValidateV1UsesEmbeddedCanonicalSchemas(t *testing.T) {
	for _, name := range schemaNames {
		t.Run(name, func(t *testing.T) {
			if err := ValidateV1(name, readExample(t, "valid", name)); err != nil {
				t.Fatalf("valid example rejected: %v", err)
			}
			if err := ValidateV1(name, readExample(t, "invalid", name)); err == nil {
				t.Fatal("invalid example accepted")
			}
		})
	}
}

func TestGitHubOAuthFixtureEmbedsValidSiteManifest(t *testing.T) {
	path := filepath.Join(
		repositoryRoot(t),
		"testdata",
		"fixtures",
		"github-node",
		"oauth-consume.json",
	)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read GitHub OAuth fixture %s: %v", path, err)
	}
	var fixture struct {
		Site any `json:"site"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatalf("decode GitHub OAuth fixture %s: %v", path, err)
	}
	if err := ValidateV1("site-manifest", fixture.Site); err != nil {
		t.Fatalf("GitHub OAuth fixture site manifest rejected: %v", err)
	}
}

func TestSiteManifestOptionDiscoveryUsesClosedAuthenticatedAdapters(t *testing.T) {
	schema := compileSchema(t, "site-manifest")
	base := readExample(t, "valid", "site-manifest").(map[string]any)
	base["endpoints"].(map[string]any)["listGroups"] = map[string]any{
		"method": "GET", "path": "/api/user/self/groups",
	}
	base["optionDiscovery"] = map[string]any{
		"groups": map[string]any{
			"endpoint": "listGroups", "origin": "site", "adapter": "new-api-session-groups",
			"credentialField": "discovery.session_ref", "identityField": "discovery.user_id",
		},
	}
	if err := schema.Validate(base); err != nil {
		t.Fatalf("authenticated site option discovery rejected: %v", err)
	}
	base["optionDiscovery"].(map[string]any)["groups"].(map[string]any)["adapter"] = "manifest-selected-code"
	if err := schema.Validate(base); err == nil {
		t.Fatal("unknown site option adapter accepted")
	}
	groups := base["optionDiscovery"].(map[string]any)["groups"].(map[string]any)
	groups["adapter"] = "new-api-session-groups"
	groups["credentialField"] = "discovery.session"
	if err := schema.Validate(base); err == nil {
		t.Fatal("site option credential field without _ref suffix accepted")
	}
}

func TestSinkConnectorManifestRequiresClosedDriver(t *testing.T) {
	schema := compileSchema(t, "connector-manifest")
	base := readExample(t, "valid", "connector-manifest").(map[string]any)
	implementation := base["implementation"].(map[string]any)

	delete(implementation, "driver")
	if err := schema.Validate(base); err == nil {
		t.Fatal("sink connector without a driver accepted")
	}

	for _, driver := range []string{"local", "sub2api", "any2api", "custom-http"} {
		implementation["driver"] = driver
		if driver == "local" {
			implementation["type"] = "go"
			delete(implementation, "endpoint")
		} else {
			implementation["type"] = "http"
			implementation["endpoint"] = "https://sink.invalid"
		}
		if err := schema.Validate(base); err != nil {
			t.Errorf("sink connector driver %q rejected: %v", driver, err)
		}
	}

	implementation["driver"] = "manifest-selected-code"
	if err := schema.Validate(base); err == nil {
		t.Fatal("unknown sink connector driver accepted")
	}

	implementation["driver"] = "local"
	implementation["type"] = "http"
	implementation["endpoint"] = "https://sink.invalid"
	if err := schema.Validate(base); err == nil {
		t.Fatal("local sink with HTTP implementation accepted")
	}

	implementation["driver"] = "sub2api"
	implementation["type"] = "go"
	delete(implementation, "endpoint")
	if err := schema.Validate(base); err == nil {
		t.Fatal("Sub2API sink with Go implementation accepted")
	}

	implementation["driver"] = "local"
	base["kind"] = "proxy"
	if err := schema.Validate(base); err == nil {
		t.Fatal("non-sink connector with a sink driver accepted")
	}
}

func TestLoadV1RejectsUnknownSchema(t *testing.T) {
	if _, err := LoadV1("unknown-contract"); err == nil {
		t.Fatal("unknown schema accepted")
	}
}
