package promptpack

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestWriteBundleCreatesDeterministicOwnerOnlyTree(t *testing.T) {
	pack := PromptPack{Files: map[string]string{
		"TASK.md":                       "fixture task\n",
		"evidence/index.json":           "[]\n",
		"schemas/v1/proposal.json":      "{}\n",
		"evidence/served-evidence.json": "{\"trust\":\"untrusted-data\"}\n",
	}}
	base := canonicalTempDir(t)
	firstRoot := filepath.Join(base, "first")
	secondRoot := filepath.Join(base, "second")
	if err := WriteBundle(firstRoot, pack); err != nil {
		t.Fatalf("write first prompt pack: %v", err)
	}
	if err := WriteBundle(secondRoot, pack); err != nil {
		t.Fatalf("write second prompt pack: %v", err)
	}

	first := snapshotBundle(t, firstRoot)
	second := snapshotBundle(t, secondRoot)
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("bundle writes are not deterministic\nfirst=%#v\nsecond=%#v", first, second)
	}
	for relative, entry := range first {
		wantMode := fs.FileMode(0o600)
		if strings.HasSuffix(relative, "/") || relative == "." {
			wantMode = 0o700
		}
		if entry.mode != wantMode {
			t.Fatalf("bundle entry %q mode=%04o want %04o", relative, entry.mode, wantMode)
		}
	}
}

func TestWriteBundleRejectsSymlinkAncestors(t *testing.T) {
	base := canonicalTempDir(t)
	outside := filepath.Join(base, "outside")
	if err := os.Mkdir(outside, 0o700); err != nil {
		t.Fatalf("create outside directory: %v", err)
	}
	linkedParent := filepath.Join(base, "linked-parent")
	if err := os.Symlink(outside, linkedParent); err != nil {
		t.Fatalf("create bundle ancestor symlink: %v", err)
	}

	err := WriteBundle(filepath.Join(linkedParent, "bundle"), PromptPack{
		Files: map[string]string{"TASK.md": "must not be written\n"},
	})
	if err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("WriteBundle symlink error=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(outside, "bundle")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("bundle was written through symlink: %v", err)
	}
}

func TestWriteBundleValidatesAllPathsBeforeFilesystemMutation(t *testing.T) {
	base := canonicalTempDir(t)
	root := filepath.Join(base, "bundle")
	err := WriteBundle(root, PromptPack{Files: map[string]string{
		"a-valid.txt":        "would otherwise be installed first\n",
		"z/../../escape.txt": "invalid\n",
	}})
	if err == nil {
		t.Fatal("WriteBundle accepted traversing path")
	}
	if _, statErr := os.Lstat(root); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("invalid bundle left destination behind: %v", statErr)
	}
	if _, statErr := os.Lstat(filepath.Join(base, "escape.txt")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("invalid bundle escaped destination: %v", statErr)
	}
}

func TestWriteBundleStagesEveryFileBeforeReplacingDestination(t *testing.T) {
	base := canonicalTempDir(t)
	root := filepath.Join(base, "bundle")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatalf("create existing bundle: %v", err)
	}
	sentinel := filepath.Join(root, "existing.txt")
	if err := os.WriteFile(sentinel, []byte("existing\n"), 0o600); err != nil {
		t.Fatalf("write existing bundle sentinel: %v", err)
	}

	// Both paths are individually valid, but they cannot coexist in one tree.
	err := WriteBundle(root, PromptPack{Files: map[string]string{
		"conflict":       "file\n",
		"conflict/child": "child\n",
	}})
	if err == nil {
		t.Fatal("WriteBundle accepted conflicting file tree")
	}
	content, readErr := os.ReadFile(sentinel)
	if readErr != nil || string(content) != "existing\n" {
		t.Fatalf("failed bundle changed existing destination: content=%q error=%v", content, readErr)
	}
	if _, statErr := os.Lstat(filepath.Join(root, "conflict")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("failed bundle left partial file: %v", statErr)
	}
}

type bundleSnapshotEntry struct {
	mode    fs.FileMode
	content string
}

func snapshotBundle(t *testing.T, root string) map[string]bundleSnapshotEntry {
	t.Helper()
	result := map[string]bundleSnapshotEntry{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if relative != "." {
				relative += "/"
			}
			result[filepath.ToSlash(relative)] = bundleSnapshotEntry{mode: info.Mode().Perm()}
			return nil
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		result[filepath.ToSlash(relative)] = bundleSnapshotEntry{
			mode: info.Mode().Perm(), content: string(content),
		}
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot bundle: %v", err)
	}
	return result
}

func canonicalTempDir(t *testing.T) string {
	t.Helper()
	real, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("resolve test temporary directory: %v", err)
	}
	return real
}
