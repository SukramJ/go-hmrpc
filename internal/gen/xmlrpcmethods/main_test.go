// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestGeneratedFilesAreCurrent regenerates into a copy of the inputs and
// compares with the checked-in catalogue and reference page.
func TestGeneratedFilesAreCurrent(t *testing.T) {
	repo := filepath.Join("..", "..", "..")
	tmp := t.TempDir()
	for _, rel := range []string{
		"internal/gen/xmlrpcmethods/sources.json",
		"internal/gen/xmlrpcmethods/homegear.txt",
		"internal/gen/xmlrpcmethods/answered.txt",
		"hmrpctest/golden/xmlrpc/VirtualDevices/system.multicall_valid.response",
		"hmrpctest/golden/xmlrpc/BidCoS-RF/system.listMethods.response",
		"hmrpctest/golden/xmlrpc/HmIP-RF/system.listMethods.response",
		"hmrpctest/golden/xmlrpc/VirtualDevices/system.listMethods.response",
	} {
		copyFile(t, filepath.Join(repo, rel), filepath.Join(tmp, rel))
	}
	if err := os.MkdirAll(filepath.Join(tmp, "docs"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := run(tmp); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"catalog_gen.go", "docs/methods.md"} {
		got, _ := os.ReadFile(filepath.Join(tmp, rel))
		want, _ := os.ReadFile(filepath.Join(repo, rel))
		// A Windows checkout may have turned the checked-in file's line
		// endings into CRLF.
		want = bytes.ReplaceAll(want, []byte("\r\n"), []byte("\n"))
		if !bytes.Equal(got, want) {
			t.Errorf("%s is stale: run go generate", rel)
		}
	}
}

func copyFile(t *testing.T, from, to string) {
	t.Helper()
	b, err := os.ReadFile(from)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(to), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestBuildRefusesInconsistentWitnesses(t *testing.T) {
	ok := sources{Methods: []source{{Name: "getValue", Effect: "read", RFD: &impl{}}}}
	listed := map[string]map[string]bool{"BidCoS-RF": {"getValue": true}}
	if _, err := build(ok, map[string]bool{}, listed); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		src    sources
		hg     map[string]bool
		listed map[string]map[string]bool
		want   string
	}{
		"rfd differs":     {ok, nil, map[string]map[string]bool{"BidCoS-RF": {"getValue": true, "x": true}}, "differ"},
		"bad effect":      {sources{Methods: []source{{Name: "a", Effect: "maybe", RFD: &impl{}}}}, nil, listed, "effect"},
		"no impl":         {sources{Methods: []source{{Name: "a", Effect: "read"}}}, nil, listed, "no implementation"},
		"homegear orphan": {ok, map[string]bool{"x": true}, listed, "no CCU process"},
	} {
		if _, err := build(c.src, c.hg, c.listed); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestRunReportsMissingInputs(t *testing.T) {
	if err := run(t.TempDir()); err == nil {
		t.Fatal("run without inputs succeeded")
	}
}

func TestAddAnsweredRefusesBadInput(t *testing.T) {
	dir := t.TempDir()
	write := func(name, s string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	write("fault.xml", `<?xml version="1.0"?><methodResponse><fault><value><struct><member><name>faultCode</name><value><i4>-1</i4></value></member><member><name>faultString</name><value>x</value></member></struct></value></fault></methodResponse>`)
	listed := func() map[string]map[string]bool { return map[string]map[string]bool{"P": {}} }
	for name, content := range map[string]string{
		"short line":   "P m\n",
		"unknown proc": "Q m fault.xml\n",
		"missing file": "P m none.xml\n",
		"fault answer": "P m fault.xml\n",
	} {
		if err := addAnswered(write("a.txt", content), dir, listed()); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if err := addAnswered(filepath.Join(dir, "none.txt"), dir, listed()); err == nil {
		t.Error("missing list accepted")
	}
}
