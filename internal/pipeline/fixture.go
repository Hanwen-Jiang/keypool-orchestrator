package pipeline

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const maxFixtureBytes = 4 * 1024 * 1024

func (runner *Runner) loadFixture(reference string) (map[string]any, error) {
	if reference == "" || filepath.IsAbs(reference) {
		return nil, fmt.Errorf("pipeline fixture reference must be relative")
	}
	cleaned := filepath.Clean(filepath.FromSlash(reference))
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return nil, fmt.Errorf("pipeline fixture reference escapes fixture root")
	}
	realRoot, err := filepath.EvalSymlinks(runner.fixtureRoot)
	if err != nil {
		return nil, fmt.Errorf("evaluate pipeline fixture root: %w", err)
	}
	candidate := filepath.Join(realRoot, cleaned)
	info, err := os.Lstat(candidate)
	if err != nil {
		return nil, fmt.Errorf("inspect pipeline fixture: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("pipeline fixture must be a regular non-symlink file")
	}
	realCandidate, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		return nil, fmt.Errorf("evaluate pipeline fixture: %w", err)
	}
	relative, err := filepath.Rel(realRoot, realCandidate)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return nil, fmt.Errorf("pipeline fixture escapes fixture root")
	}
	file, err := os.Open(realCandidate)
	if err != nil {
		return nil, fmt.Errorf("open pipeline fixture: %w", err)
	}
	defer file.Close()
	encoded, err := io.ReadAll(io.LimitReader(file, maxFixtureBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read pipeline fixture: %w", err)
	}
	if len(encoded) > maxFixtureBytes {
		return nil, fmt.Errorf("pipeline fixture exceeds size limit")
	}
	var fixture map[string]any
	if err := json.Unmarshal(encoded, &fixture); err != nil {
		return nil, fmt.Errorf("decode pipeline fixture: %w", err)
	}
	if fixture == nil {
		return nil, fmt.Errorf("pipeline fixture must be a JSON object")
	}
	return fixture, nil
}
