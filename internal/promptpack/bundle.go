package promptpack

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func WriteBundle(root string, pack PromptPack) error {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root || filepath.Dir(root) == root {
		return fmt.Errorf("prompt-pack bundle root must be a canonical absolute non-volume path")
	}
	paths, err := validateBundleFiles(pack.Files)
	if err != nil {
		return err
	}
	if err := rejectSymlinkPath(root); err != nil {
		return err
	}
	if info, err := os.Lstat(root); err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("prompt-pack bundle root must be a non-symlink directory")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect prompt-pack root: %w", err)
	}

	parent := filepath.Dir(root)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return fmt.Errorf("create prompt-pack parent: %w", err)
	}
	if err := rejectSymlinkPath(root); err != nil {
		return err
	}
	staging, err := os.MkdirTemp(parent, "."+filepath.Base(root)+".prompt-pack-stage-*")
	if err != nil {
		return fmt.Errorf("create prompt-pack staging directory: %w", err)
	}
	stagingInstalled := false
	defer func() {
		if !stagingInstalled {
			_ = os.RemoveAll(staging)
		}
	}()
	if err := os.Chmod(staging, 0o700); err != nil {
		return fmt.Errorf("restrict prompt-pack staging directory: %w", err)
	}
	for _, relative := range paths {
		target := filepath.Join(staging, filepath.FromSlash(relative))
		if err := makePrivateDirectories(staging, filepath.Dir(target)); err != nil {
			return fmt.Errorf("create prompt-pack directory for %q: %w", relative, err)
		}
		if err := writeBundleFile(target, pack.Files[relative]); err != nil {
			return fmt.Errorf("stage prompt-pack file %q: %w", relative, err)
		}
	}
	if err := rejectSymlinkPath(root); err != nil {
		return err
	}
	if _, err := os.Lstat(root); errors.Is(err, os.ErrNotExist) {
		if err := os.Rename(staging, root); err != nil {
			return fmt.Errorf("install prompt-pack bundle: %w", err)
		}
		stagingInstalled = true
		return nil
	} else if err != nil {
		return fmt.Errorf("inspect prompt-pack destination before install: %w", err)
	}

	backup, err := os.MkdirTemp(parent, "."+filepath.Base(root)+".prompt-pack-backup-*")
	if err != nil {
		return fmt.Errorf("reserve prompt-pack backup path: %w", err)
	}
	if err := os.Remove(backup); err != nil {
		return fmt.Errorf("prepare prompt-pack backup path: %w", err)
	}
	if err := os.Rename(root, backup); err != nil {
		return fmt.Errorf("back up existing prompt-pack bundle: %w", err)
	}
	if err := os.Rename(staging, root); err != nil {
		restoreErr := os.Rename(backup, root)
		if restoreErr != nil {
			return fmt.Errorf("install prompt-pack bundle: %w; restore destination: %v", err, restoreErr)
		}
		return fmt.Errorf("install prompt-pack bundle: %w", err)
	}
	stagingInstalled = true
	if err := os.RemoveAll(backup); err != nil {
		return fmt.Errorf("remove replaced prompt-pack bundle: %w", err)
	}
	return nil
}

func validateBundleFiles(files map[string]string) ([]string, error) {
	if len(files) == 0 {
		return nil, fmt.Errorf("prompt-pack bundle requires at least one file")
	}
	paths := sortedFilePaths(files)
	for _, relative := range paths {
		if err := validateCanonicalBundlePath(relative); err != nil {
			return nil, fmt.Errorf("prompt-pack file %q: %w", relative, err)
		}
		ancestor := relative
		for {
			separator := strings.LastIndexByte(ancestor, '/')
			if separator < 0 {
				break
			}
			ancestor = ancestor[:separator]
			if _, conflict := files[ancestor]; conflict {
				return nil, fmt.Errorf("prompt-pack file %q conflicts with descendant %q", ancestor, relative)
			}
		}
	}
	return paths, nil
}

func rejectSymlinkPath(path string) error {
	for current := path; ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		switch {
		case err == nil && info.Mode()&os.ModeSymlink != 0:
			return fmt.Errorf("prompt-pack path contains symlink ancestor %q", current)
		case err != nil && !errors.Is(err, os.ErrNotExist):
			return fmt.Errorf("inspect prompt-pack path %q: %w", current, err)
		}
		parent := filepath.Dir(current)
		if parent == current {
			return nil
		}
	}
}

func makePrivateDirectories(root, directory string) error {
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return err
	}
	for current := directory; ; current = filepath.Dir(current) {
		if err := os.Chmod(current, 0o700); err != nil {
			return err
		}
		if current == root {
			return nil
		}
		if filepath.Dir(current) == current {
			return fmt.Errorf("prompt-pack directory escaped staging root")
		}
	}
}

func writeBundleFile(path, content string) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	cleanup := func() {
		_ = file.Close()
		_ = os.Remove(path)
	}
	if err := file.Chmod(0o600); err != nil {
		cleanup()
		return err
	}
	if _, err := file.WriteString(content); err != nil {
		cleanup()
		return err
	}
	if err := file.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(path)
		return err
	}
	return nil
}
