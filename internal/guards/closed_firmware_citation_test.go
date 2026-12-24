// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package guards

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// closedFirmwareRule is one pattern that marks a citation into the closed
// binary of a CCU service rather than into its observable behaviour.
type closedFirmwareRule struct {
	label string
	re    *regexp.Regexp
}

// closedFirmwareRules are the shapes such a citation takes. Every internal
// class of the closed HmIP server carries a package prefix, so the prefix rule
// catches a citation of any class without this file having to name one. The
// disassembly vocabulary catches the way such facts are usually obtained.
//
// The reasoning is in docs/provenance.md.
func closedFirmwareRules() []closedFirmwareRule {
	return []closedFirmwareRule{
		{"package-qualified class", regexp.MustCompile(`\bde\.eq3\.`)},
		{"disassembly vocabulary", regexp.MustCompile(`(?i)\b(?:javap|bytecode|decompil\w*)`)},
	}
}

func matchClosedFirmware(line string) (string, bool) {
	for _, r := range closedFirmwareRules() {
		if r.re.MatchString(line) {
			return r.label, true
		}
	}
	return "", false
}

// TestClosedFirmwareRulesBite measures the patterns on lines of both kinds:
// the citation shapes that are rejected, and the neighbouring vocabulary that
// must stay legal, above all the service's own name.
func TestClosedFirmwareRulesBite(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		line string
		want bool
	}{
		{"// (HMIPServer de.eq3.cbcs.legacy.Foo#bar)", true},
		{"The handler lives in de.eq3.hmip.Something.", true},
		{"// read off with javap", true},
		{"// found in the Bytecode", true},
		{"// recovered by decompiling the jar", true},
		{"// HMIPServer throws NotImplementedException for replaceDevice", false},
		{"The HMIPServer rejects the call with a fault.", false},
		{"// the zero-padded grammar RepetitionsLabel formats", false},
		{"// Mirrors matter.js SwitchServer.ts (#handleSwitchPositionChange)", false},
		{`// logged "Could not execute BackendUpdateDevicesCommand"`, false},
		{"// eq3 devices report the same value", false},
	} {
		if _, got := matchClosedFirmware(tc.line); got != tc.want {
			t.Errorf("matchClosedFirmware(%q) = %v, want %v", tc.line, got, tc.want)
		}
	}
}

// TestNoClosedFirmwareInternalsInGoComments rejects a comment line that cites
// the closed HmIP server by its internals. Only comment lines are scanned. The
// guard files of this package are exempt because they spell the patterns out.
func TestNoClosedFirmwareInternalsInGoComments(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	var hits []string
	walkFiles(t, root, isGoFile, func(path, rel string, content []byte) {
		if isGuardFile(root, path) {
			return
		}
		for i, line := range strings.Split(string(content), "\n") {
			if !isCommentLine(line) {
				continue
			}
			if label, ok := matchClosedFirmware(strings.TrimSpace(line)); ok {
				hits = append(hits, fmt.Sprintf("  %s:%d [%s]\n    %s", rel, i+1, label, strings.TrimSpace(line)))
			}
		}
	})
	reportClosedFirmwareHits(t, hits)
}

// TestNoClosedFirmwareInternalsInMarkdown applies the same rules to every
// Markdown file and to the JSON files under docs/: all of them are public.
func TestNoClosedFirmwareInternalsInMarkdown(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	keep := func(rel string) bool {
		return strings.HasSuffix(rel, ".md") ||
			(strings.HasSuffix(rel, ".json") && strings.HasPrefix(rel, "docs"+string(filepath.Separator)))
	}
	var hits []string
	walkFiles(t, root, keep, func(path, rel string, content []byte) {
		for i, line := range strings.Split(string(content), "\n") {
			if label, ok := matchClosedFirmware(line); ok {
				hits = append(hits, fmt.Sprintf("  %s:%d [%s]\n    %s", rel, i+1, label, strings.TrimSpace(line)))
			}
		}
	})
	reportClosedFirmwareHits(t, hits)
}

func reportClosedFirmwareHits(t *testing.T, hits []string) {
	t.Helper()
	if len(hits) == 0 {
		return
	}
	t.Fatalf("%d line(s) cite the closed HmIP server by its internals:\n\n%s\n\n"+
		"State the behaviour and cite what a reader can check from the outside: the\n"+
		"paramset description, an observed wire fault or log line, a test in this repo,\n"+
		"or open firmware sources. The reasoning is in docs/provenance.md.",
		len(hits), strings.Join(hits, "\n"))
}
