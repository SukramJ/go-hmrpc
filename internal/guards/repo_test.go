// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package guards

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// skipDirNames are directories no guard descends into: version-control
// metadata, agent worktrees (checkouts of other branches) and vendored assets.
var skipDirNames = map[string]bool{
	".git": true, ".claude": true, "node_modules": true, "spa_dist": true, "vendor": true,
}

// repoRoot returns the module root, found by walking up from the working
// directory to the nearest go.mod.
func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.mod found above the working directory")
		}
		dir = parent
	}
}

// isGuardFile reports whether path is a test file of this package. Guard files
// enumerate the forbidden patterns in their own prose and are exempt.
func isGuardFile(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return false
	}
	return filepath.Dir(rel) == filepath.Join("internal", "guards")
}

// walkFiles calls visit for every regular file under root whose path passes
// keep, skipping the directories in skipDirNames.
func walkFiles(t *testing.T, root string, keep func(rel string) bool, visit func(path, rel string, content []byte)) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != root && skipDirNames[d.Name()] {
				return filepath.SkipDir
			}
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		if !keep(rel) {
			return nil
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		visit(path, rel, content)
		return nil
	})
	if err != nil {
		t.Fatalf("walk %q: %v", root, err)
	}
}

func isGoFile(rel string) bool { return strings.HasSuffix(rel, ".go") }

// isCommentLine reports whether a source line is a `//` comment line.
func isCommentLine(line string) bool {
	return strings.HasPrefix(strings.TrimSpace(line), "//")
}
