// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from OpenCCU-Base WebUI, Copyright eQ-3 AG and OpenCCU Contributors, Apache-2.0.

package jsonrpc

import (
	"slices"
	"sort"
	"testing"
)

func TestMethodsAreSortedAndUnique(t *testing.T) {
	t.Parallel()
	ms := Methods()
	if len(ms) == 0 {
		t.Fatal("the catalogue is empty")
	}
	names := make([]string, len(ms))
	for i, m := range ms {
		names[i] = m.Name
	}
	if !sort.StringsAreSorted(names) {
		t.Error("Methods() is not sorted by name")
	}
	seen := map[string]bool{}
	for _, n := range names {
		if seen[n] {
			t.Errorf("method %q appears twice", n)
		}
		seen[n] = true
	}
}

func TestMethodsReturnsACopy(t *testing.T) {
	t.Parallel()
	ms := Methods()
	idx := slices.IndexFunc(ms, func(m Method) bool { return m.Name == "Interface.setLinkInfo" })
	if idx < 0 {
		t.Fatal("Interface.setLinkInfo is not in the catalogue")
	}
	ms[idx].Args[0] = "mutated"
	ms[idx].Name = "mutated"
	again, ok := Lookup("Interface.setLinkInfo")
	if !ok || again.Args[0] != "interface" {
		t.Fatalf("mutating the Methods() result changed the catalogue: %+v", again)
	}
}

func TestLookupReturnsACopy(t *testing.T) {
	t.Parallel()
	m, ok := Lookup("Interface.setLinkInfo")
	if !ok {
		t.Fatal("Interface.setLinkInfo is not in the catalogue")
	}
	m.Args[0] = "mutated"
	again, _ := Lookup("Interface.setLinkInfo")
	if again.Args[0] != "interface" {
		t.Fatalf("mutating the Lookup result changed the catalogue: %+v", again)
	}
}

func TestLookupMissesAnUnknownMethod(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"", "No.suchMethod", "interface.setLinkInfo", "Interface.setLinkInfo "} {
		if m, ok := Lookup(name); ok {
			t.Errorf("Lookup(%q) = %+v, want a miss", name, m)
		}
	}
}

func TestLookupFindsEveryCatalogueEntry(t *testing.T) {
	t.Parallel()
	for _, want := range Methods() {
		got, ok := Lookup(want.Name)
		if !ok || got.Name != want.Name || got.Level != want.Level || got.Session != want.Session ||
			!slices.Equal(got.Args, want.Args) {
			t.Errorf("Lookup(%q) = %+v, %v; want %+v", want.Name, got, ok, want)
		}
	}
}

func TestLevelString(t *testing.T) {
	t.Parallel()
	for lvl, want := range map[Level]string{
		LevelNone: "NONE", LevelGuest: "GUEST", LevelUser: "USER", LevelAdmin: "ADMIN",
		Level(-1): "UNKNOWN", Level(99): "UNKNOWN",
	} {
		if got := lvl.String(); got != want {
			t.Errorf("Level(%d).String() = %q, want %q", int(lvl), got, want)
		}
	}
}

func TestLevelsAreOrderedLowestFirst(t *testing.T) {
	t.Parallel()
	if LevelNone >= LevelGuest || LevelGuest >= LevelUser || LevelUser >= LevelAdmin {
		t.Error("the levels are not ordered NONE < GUEST < USER < ADMIN")
	}
}

func TestCatalogueRevisionIsSet(t *testing.T) {
	t.Parallel()
	if CatalogueRevision() == "" {
		t.Error("CatalogueRevision is empty")
	}
}

// The expected entries below were read from www/api/methods.conf of the
// OpenCCU-Base revision the catalogue is generated from.
func TestCatalogueEntriesMatchTheMethodTable(t *testing.T) {
	t.Parallel()
	for _, want := range []Method{
		{Name: "Interface.setLinkInfo", Level: LevelAdmin, Session: true, Args: []string{"interface", "sender", "receiver", "name", "description"}},
		{Name: "Interface.isPresent", Level: LevelNone, Session: false, Args: []string{"interface"}},
		{Name: "ReGa.runScript", Level: LevelAdmin, Session: true, Args: []string{"script"}},
		{Name: "Channel.setName", Level: LevelAdmin, Session: true, Args: []string{"id"}},
	} {
		got, ok := Lookup(want.Name)
		if !ok {
			t.Errorf("%s is not in the catalogue", want.Name)
			continue
		}
		if got.Level != want.Level || got.Session != want.Session || !slices.Equal(got.Args, want.Args) {
			t.Errorf("%s = %+v, want %+v", want.Name, got, want)
		}
	}
}

func TestCatalogueArgsNeverListTheSessionParameter(t *testing.T) {
	t.Parallel()
	for _, m := range Methods() {
		if slices.Contains(m.Args, sessionParamKey) {
			t.Errorf("%s lists %s among Args; Session carries it", m.Name, sessionParamKey)
		}
	}
}

func TestCatalogueCarriesTheTableInfo(t *testing.T) {
	t.Parallel()
	m, ok := Lookup("Interface.isPresent")
	if !ok {
		t.Fatal("Interface.isPresent not in the catalogue")
	}
	// Verbatim from methods.conf, including the table's stray parenthesis.
	if want := "Prüft, ob der Dienst der betreffenden Schnittstelle läuft)"; m.Info != want {
		t.Errorf("Info = %q, want %q", m.Info, want)
	}
}
