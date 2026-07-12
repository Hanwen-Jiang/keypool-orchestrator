package workers

import (
	"reflect"
	"testing"
)

func TestProcessEnvironmentOverridesInheritedValuesUniquely(t *testing.T) {
	merged, err := mergeProcessEnvironment(
		[]string{
			"PATH=/fixture/bin",
			"KEYPOOL_ENABLE_LIVE_WORKERS=1",
			"KEYPOOL_ENABLE_LIVE_TESTS=1",
			"KEYPOOL_ENABLE_LIVE_WORKERS=true",
		},
		[]string{"KEYPOOL_ENABLE_LIVE_WORKERS=0", "PYTHONPATH=/fixture/python"},
	)
	if err != nil {
		t.Fatalf("merge process environment: %v", err)
	}
	want := []string{
		"PATH=/fixture/bin",
		"KEYPOOL_ENABLE_LIVE_TESTS=1",
		"KEYPOOL_ENABLE_LIVE_WORKERS=0",
		"PYTHONPATH=/fixture/python",
	}
	if !reflect.DeepEqual(merged, want) {
		t.Fatalf("merged process environment=%v want %v", merged, want)
	}
	for _, override := range []string{"", "MISSING_VALUE", "=empty-name", "BAD\x00NAME=value"} {
		if _, err := mergeProcessEnvironment(nil, []string{override}); err == nil {
			t.Fatalf("invalid process override %q was accepted", override)
		}
	}
}
