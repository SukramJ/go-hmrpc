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

// germanWordRule builds the match for one forbidden German word.
//
// Go's `\b` is defined over ASCII word characters only, so the leading
// boundary in a literal like `\büber\b` demands a transition between two
// characters that are both non-word from its point of view. That transition
// never exists, so the rule compiles, reads as though it works, and matches
// nothing at all. Delimiting on "not a Unicode letter" instead preserves the
// word-boundary intent for every word, whichever alphabet it starts or ends in.
//
// The match stays case-sensitive on purpose: German nouns that legitimately
// appear in prose are capitalised and are not what this rule is after.
func germanWordRule(word string) *regexp.Regexp {
	return regexp.MustCompile(`(?:^|[^\p{L}])` + regexp.QuoteMeta(word) + `(?:[^\p{L}]|$)`)
}

// TestGermanWordRuleBites measures the rule instead of trusting it. The
// umlaut-initial word is the case a plain `\b` literal never matched.
func TestGermanWordRuleBites(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		word string
		line string
		want bool
	}{
		{"über", "// der Wert wird über den Bus geliefert", true},
		{"über", "// überall", false},
		{"über", "// Übersicht over the cluster set", false},
		{"müssen", "// beide müssen gesetzt sein", true},
		{"nicht", "// darf nicht leer sein", true},
		{"soll", "// solid state, not a German word", false},
		{"damit", "// damitigation is not a word either", false},
	} {
		if got := germanWordRule(tc.word).MatchString(tc.line); got != tc.want {
			t.Errorf("germanWordRule(%q).MatchString(%q) = %v, want %v", tc.word, tc.line, got, tc.want)
		}
	}
}

type purityRule struct {
	label string
	re    *regexp.Regexp
}

// purityRules are the patterns forbidden in `//` comment lines: tracking tags
// that belong in an issue tracker or commit message, not in code a future
// reader has to understand.
func purityRules() []purityRule {
	tagRules := []purityRule{
		// Wave / phase / migration-step markers.
		{"Wave-N numbering", regexp.MustCompile(`\bWave-\d+\b`)},
		{"Wave N numbering", regexp.MustCompile(`\bWave\s+\d+\b`)},
		{"wave<N> tag", regexp.MustCompile(`\bwave\d+\b`)},
		{"W<N>-<X> wave tag", regexp.MustCompile(`\bW\d+-[A-Z]\d*\b`)},
		{"Welle N numbering", regexp.MustCompile(`\bWelle\s+\d+\b`)},
		{"Phase-N tag", regexp.MustCompile(`\bPhase-\d+[a-z]?\b`)},
		{"Phase N tag", regexp.MustCompile(`\bPhase\s+\d+\b`)},
		{"migration step N", regexp.MustCompile(`\bmigration step \d+\b`)},
		// Audit item and tracking codes.
		{"Audit item A<N>-L<N>", regexp.MustCompile(`\bA\d+-L\d+\b`)},
		{"L<digit>.<digit> audit item", regexp.MustCompile(`\bL\d+\.\d+\b`)},
		{"M-code M<4digits>", regexp.MustCompile(`\bM\d{4}\b`)},
		{"G-code G-<N>", regexp.MustCompile(`\bG-\d+\b`)},
		{"QW-<N> item", regexp.MustCompile(`\bQW-\d+\b`)},
		{"V<N>-N<N> item", regexp.MustCompile(`\bV\d+-N\d+\b`)},
		{"Q-<N> item", regexp.MustCompile(`\bQ-\d+\b`)},
		// Audit date stamps.
		{"audit date stamp", regexp.MustCompile(`\b2026-0[456]-\d{2}\b`)},
		// Drift-ID tracking codes, in every shape observed.
		{"drift-ID tracking code", regexp.MustCompile(`\b[Dd]rift L\d+`)},
		{"bare drift-ID L<x>-D<y>", regexp.MustCompile(`\bL\d+-D\d+\b`)},
		{"drift-ID L<x>-NEW", regexp.MustCompile(`\bL\d+-NEW(-\d+|-D\d+)?\b`)},
		{"drift-ID L<x>-OC", regexp.MustCompile(`\bL\d+-OC-\d+\b`)},
		{"drift-ID FUTURE placeholder", regexp.MustCompile(`\bL\d+[a-z]?-D\w*FUTURE\w*\b`)},
		// Audit-run references.
		{"audit run reference", regexp.MustCompile(`\baudit run #\d+\b`)},
		{"parity audit reference", regexp.MustCompile(`\bparity audit\b`)},
		{"parity sweep reference", regexp.MustCompile(`\bparity sweep\b`)},
		{"audit token: MANDATORY-FEHLT", regexp.MustCompile(`\bMANDATORY-FEHLT\b`)},
		// German abbreviations: both ends are ASCII, so plain `\b` is sound.
		{"German abbrev: bzw.", regexp.MustCompile(`\bbzw\.`)},
		{"German abbrev: z.B.", regexp.MustCompile(`\bz\.\s?B\.`)},
	}
	// German function words that almost never occur in English technical prose.
	germanWords := []string{
		"darf", "soll", "muss", "nicht", "über", "dürfen", "müssen", "während",
		"damit", "dafür", "daher", "liefert", "dass", "prüft", "prüfen", "stimmt",
		"überein", "bereits", "jedoch", "geprüft", "sind", "wird", "werden",
		"eine", "einen", "einer", "keine", "sowie", "erwartet", "fehlt",
		"enthält", "erlaubt", "ergänzt",
	}
	rules := make([]purityRule, 0, len(tagRules)+len(germanWords))
	rules = append(rules, tagRules...)
	for _, w := range germanWords {
		rules = append(rules, purityRule{"German: " + w, germanWordRule(w)})
	}
	return rules
}

func matchPurity(rules []purityRule, line string) (string, bool) {
	for _, r := range rules {
		if r.re.MatchString(line) {
			return r.label, true
		}
	}
	return "", false
}

// TestDocPurityRulesBite measures the tag rules on both sides: the shapes that
// must be rejected and the neighbouring prose that must stay legal. Projects
// this repository cites as references are not provenance violations.
func TestDocPurityRulesBite(t *testing.T) {
	t.Parallel()
	rules := purityRules()
	for _, tc := range []struct {
		line string
		want bool
	}{
		{"// Wave 3 follow-up", true},
		{"// see wave4 cleanup", true},
		{"// W6-A leftover", true},
		{"// Welle 2 cleanup", true},
		{"// Phase-3a tag", true},
		{"// A3-L05 tracked", true},
		{"// G-24 item", true},
		{"// added 2026-05-14", true},
		{"// Drift L0-D01", true},
		{"// parity audit row", true},
		{"// das darf nicht leer sein", true},
		{"// siehe z.B. den Bus", true},
		{"// the wave of retries backs off", false},
		{"// a phase of the handshake", false},
		{"// mirrors aiohomematic's paramset handling", false},
		{"// reference: openccu-data extracts", false},
		{"// Übersicht of the transport set", false},
		{"// released 2026-11-02", false},
	} {
		if _, got := matchPurity(rules, tc.line); got != tc.want {
			t.Errorf("matchPurity(%q) = %v, want %v", tc.line, got, tc.want)
		}
	}
}

// TestDocPurity scans every `//` comment line of every .go file in the
// repository and fails on a tracking tag: wave / phase / welle numbers, audit
// item and drift IDs, audit date stamps, and German function words or
// abbreviations. Comments state what the code does and why, not which audit row
// or work item requested it. Only comment lines are scanned; identifiers and
// string literals are not. The guard files of this package are exempt because
// they enumerate the patterns.
func TestDocPurity(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	rules := purityRules()

	var hits []string
	walkFiles(t, root, isGoFile, func(path, rel string, content []byte) {
		if isGuardFile(root, path) {
			return
		}
		for i, line := range strings.Split(string(content), "\n") {
			if !isCommentLine(line) {
				continue
			}
			if label, ok := matchPurity(rules, strings.TrimSpace(line)); ok {
				hits = append(hits, fmt.Sprintf("  %s:%d [%s]\n    %s", rel, i+1, label, strings.TrimSpace(line)))
			}
		}
	})
	if len(hits) == 0 {
		return
	}
	t.Fatalf("doc_purity: %d comment line(s) contain forbidden tracking patterns:\n\n%s\n\n"+
		"Remove the tag and keep the rationale: a comment describes what the code does\n"+
		"and why, not which audit row or work item asked for it.",
		len(hits), strings.Join(hits, "\n"))
}

// TestDocPurity_MarkdownRefsExist fails when a `//` comment names a Markdown
// file that does not exist. A comment may cite only documents that are checked
// in; a pointer to a transient note rots within weeks. A reference resolves
// either from the repository root or from the commenting file's directory.
func TestDocPurity_MarkdownRefsExist(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	mdRefRE := regexp.MustCompile(`[A-Za-z0-9_./-]+\.md\b`)

	var missing []string
	walkFiles(t, root, isGoFile, func(path, rel string, content []byte) {
		if isGuardFile(root, path) {
			return
		}
		for i, line := range strings.Split(string(content), "\n") {
			if !isCommentLine(line) {
				continue
			}
			for _, ref := range mdRefRE.FindAllString(strings.TrimSpace(line), -1) {
				if _, err := os.Stat(filepath.Join(root, ref)); err == nil {
					continue
				}
				if _, err := os.Stat(filepath.Join(filepath.Dir(path), ref)); err == nil {
					continue
				}
				missing = append(missing, fmt.Sprintf("  %s:%d [%s]\n    %s", rel, i+1, ref, strings.TrimSpace(line)))
			}
		}
	})
	if len(missing) == 0 {
		return
	}
	t.Fatalf("doc_purity: %d markdown reference(s) point at non-existent files:\n\n%s\n\n"+
		"Restore the referenced file at the cited path or remove the reference.\n"+
		"Comments may cite only durable, checked-in documents.",
		len(missing), strings.Join(missing, "\n"))
}
