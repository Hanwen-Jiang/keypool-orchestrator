package config

import "testing"

func TestProfileInstanceKeyPreservesStableSegmentsAndHashesOtherIDs(t *testing.T) {
	for input, want := range map[string]string{
		"sink-sub2api": "sink-sub2api",
		"Site_42":      "Site_42",
		"sink.panel/a": "id-8179aa5b3df0",
	} {
		if got := ProfileInstanceKey(input); got != want {
			t.Errorf("ProfileInstanceKey(%q)=%q want %q", input, got, want)
		}
	}
}
