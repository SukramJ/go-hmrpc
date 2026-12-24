// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package guards

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// markdownLinkRE matches the `[text](url)` shape; url runs to the first
// whitespace or closing parenthesis. Reference-style links are out of scope.
var markdownLinkRE = regexp.MustCompile(`\[(?:[^\]]*)\]\(([^)\s]+)\)`)

// linkTarget reduces a link URL to the file path it names. ok is false when
// the link needs no file resolution: an external URL, a mail or phone scheme,
// or a pure in-page anchor.
func linkTarget(url string) (string, bool) {
	for _, p := range []string{"http://", "https://", "mailto:", "tel:", "ftp://", "#"} {
		if strings.HasPrefix(url, p) {
			return "", false
		}
	}
	if idx := strings.Index(url, "#"); idx >= 0 {
		url = url[:idx]
	}
	return url, url != ""
}

// TestLinkTargetBites measures the link filter on both sides.
func TestLinkTargetBites(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		url    string
		want   string
		wantOK bool
	}{
		{"docs/a.md", "docs/a.md", true},
		{"docs/a.md#section", "docs/a.md", true},
		{"/docs/a.md", "/docs/a.md", true},
		{"https://example.org/a.md", "", false},
		{"mailto:me@example.org", "", false},
		{"#anchor", "", false},
	} {
		got, ok := linkTarget(tc.url)
		if got != tc.want || ok != tc.wantOK {
			t.Errorf("linkTarget(%q) = (%q, %v), want (%q, %v)", tc.url, got, ok, tc.want, tc.wantOK)
		}
	}
}

// TestMarkdownLinksValid fails when a Markdown link `[text](path)` in any .md
// file resolves to a file or directory that does not exist.
//
// A relative path resolves against the linking file's directory, an absolute
// one (leading `/`) against the repository root. A `#anchor` fragment is
// stripped before resolution; anchor existence is not validated. External URLs
// are skipped.
func TestMarkdownLinksValid(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)

	var broken []string
	walkFiles(t, root, func(rel string) bool { return strings.HasSuffix(rel, ".md") }, func(path, rel string, content []byte) {
		baseDir := filepath.Dir(path)
		for i, line := range strings.Split(string(content), "\n") {
			for _, m := range markdownLinkRE.FindAllStringSubmatch(line, -1) {
				target, ok := linkTarget(m[1])
				if !ok {
					continue
				}
				candidate := filepath.Join(baseDir, target)
				if strings.HasPrefix(target, "/") {
					candidate = filepath.Join(root, target)
				}
				if _, err := os.Stat(candidate); err == nil {
					continue
				}
				display := strings.TrimSpace(line)
				if len(display) > 160 {
					display = display[:160] + "..."
				}
				broken = append(broken, fmt.Sprintf("  %s:%d -> %s\n    %s", rel, i+1, target, display))
			}
		}
	})
	if len(broken) == 0 {
		return
	}
	t.Fatalf("markdown_links: %d broken `[text](path)` link(s):\n\n%s\n\n"+
		"Restore the referenced file or remove the link.",
		len(broken), strings.Join(broken, "\n"))
}
