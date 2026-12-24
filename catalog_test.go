// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpc_test

import (
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
)

func TestCatalogEntries(t *testing.T) {
	for _, c := range []struct {
		name   string
		procs  hmrpc.Process
		effect hmrpc.Effect
		resend bool
		hg     bool
	}{
		{"getValue", hmrpc.ProcBidCosRF | hmrpc.ProcBidCosWired | hmrpc.ProcHmIPRF | hmrpc.ProcVirtualDevices, hmrpc.EffectRead, true, true},
		{"setValue", hmrpc.ProcBidCosRF | hmrpc.ProcBidCosWired | hmrpc.ProcHmIPRF | hmrpc.ProcVirtualDevices, hmrpc.EffectWrite, false, true},
		{"system.multicall", hmrpc.ProcBidCosRF | hmrpc.ProcBidCosWired | hmrpc.ProcHmIPRF | hmrpc.ProcVirtualDevices, hmrpc.EffectWrite, false, true},
		{"installFirmware", hmrpc.ProcHmIPRF, hmrpc.EffectUnknown, false, false},
		{"searchDevices", hmrpc.ProcBidCosWired | hmrpc.ProcHmIPRF, hmrpc.EffectWrite, true, true},
	} {
		m, ok := hmrpc.LookupMethod(c.name)
		if !ok {
			t.Errorf("%s missing", c.name)
			continue
		}
		if m.Processes != c.procs || m.Effect != c.effect || m.ResendSafe != c.resend || m.Homegear != c.hg {
			t.Errorf("%s = %v %v resend=%v homegear=%v", c.name, m.Processes, m.Effect, m.ResendSafe, m.Homegear)
		}
		if c.effect == hmrpc.EffectUnknown && (m.Source != "" || m.Params != nil) {
			t.Errorf("%s: a method without open implementation must cite nothing", c.name)
		}
		if c.effect != hmrpc.EffectUnknown && m.Source == "" {
			t.Errorf("%s: no source", c.name)
		}
	}
	if _, ok := hmrpc.LookupMethod("noSuchMethod"); ok {
		t.Fatal("unknown method found")
	}
}

func TestCatalogIsSortedAndCopied(t *testing.T) {
	ms := hmrpc.Methods()
	if len(ms) < 50 {
		t.Fatalf("%d methods", len(ms))
	}
	for i := 1; i < len(ms); i++ {
		if ms[i-1].Name >= ms[i].Name {
			t.Fatalf("not sorted at %s", ms[i].Name)
		}
	}
	for i := range ms {
		if len(ms[i].Params) > 0 {
			ms[i].Params[0].Name = "changed"
			break
		}
	}
	for _, m := range hmrpc.Methods() {
		for _, p := range m.Params {
			if p.Name == "changed" {
				t.Fatal("Methods shares its Params with the catalogue")
			}
		}
	}
	m, _ := hmrpc.LookupMethod("putParamset")
	m.Params[0].Name = "changed"
	if m2, _ := hmrpc.LookupMethod("putParamset"); m2.Params[0].Name == "changed" {
		t.Fatal("LookupMethod shares its Params with the catalogue")
	}
	if hmrpc.CatalogRevision == "" {
		t.Fatal("no revision")
	}
}

func TestProcessAndEffectStrings(t *testing.T) {
	if s := (hmrpc.ProcBidCosRF | hmrpc.ProcVirtualDevices).String(); s != "BidCos-RF|VirtualDevices" {
		t.Fatal(s)
	}
	if hmrpc.Process(0).String() != "" {
		t.Fatal("empty set")
	}
	for e, want := range map[hmrpc.Effect]string{hmrpc.EffectRead: "read", hmrpc.EffectWrite: "write", hmrpc.EffectUnknown: "unknown"} {
		if e.String() != want {
			t.Errorf("%d = %s", e, e.String())
		}
	}
	m, _ := hmrpc.LookupMethod("getValue")
	if !m.ServedBy(hmrpc.ProcHmIPRF|hmrpc.ProcBidCosRF) || m.ServedBy(0) {
		t.Fatal("ServedBy")
	}
	if m, _ := hmrpc.LookupMethod("installFirmware"); m.ServedBy(hmrpc.ProcBidCosRF) {
		t.Fatal("installFirmware is HmIP-RF only")
	}
}
