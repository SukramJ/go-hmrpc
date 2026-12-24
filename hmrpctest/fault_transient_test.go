// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpctest_test

import (
	"bytes"
	"testing"

	"sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/hmrpctest"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// TestCapturedFaultsClassifyAsTheWireSays reads the listed faults of the
// golden corpus and pins their classification: a -1 naming an unknown method
// is permanent, so the retrier leaves it alone, and the codes the catalogue
// calls permanent stay permanent. The faults are decoded from the
// captures, not retyped, so a process that words its fault differently
// shows up here.
func TestCapturedFaultsClassifyAsTheWireSays(t *testing.T) {
	ex, err := hmrpctest.Exchanges()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{
		"xmlrpc BidCoS-RF fault_unknown_method":   false, // -1 "system.notAMethod: unknown method name"
		"binrpc CUxD system.multicall":            false, // -1 "system.multicall: unknown.method name"
		"xmlrpc BidCoS-RF fault_unknown_device":   false, // -2
		"xmlrpc BidCoS-RF fault_unknown_paramset": false, // -3
		"xmlrpc HmIP-RF fault_unknown_device":     false, // -2
		"binrpc CUxD fault_unknown_device":        false, // -2
	}
	seen := map[string]bool{}
	for _, e := range ex {
		key := e.Protocol + " " + e.Target + " " + e.Name
		wantTransient, ok := want[key]
		if !ok {
			continue
		}
		body, err := e.Response()
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		var f *hmrpc.Fault
		switch e.Protocol {
		case "xmlrpc":
			mr, err := xmlrpc.DecodeResponse(bytes.NewReader(body))
			if err != nil {
				t.Fatalf("%s: decode: %v", key, err)
			}
			f = mr.Fault
		case "binrpc":
			r, err := binrpc.ReadResponse(bytes.NewReader(body))
			if err != nil {
				t.Fatalf("%s: decode: %v", key, err)
			}
			f = r.Fault
		}
		if f == nil {
			t.Fatalf("%s: the capture holds no fault", key)
		}
		seen[key] = true
		if got := f.Transient(); got != wantTransient {
			t.Errorf("%s: fault %d %q: Transient() = %v, want %v", key, f.Code, f.Message, got, wantTransient)
		}
	}
	for key := range want {
		if !seen[key] {
			t.Errorf("%s: not in the golden corpus", key)
		}
	}
}

// TestGeneralFaultStaysTransient is the control for the case above: a -1
// that names no permanent condition is still transient, because a device
// that did not answer is reported the same way.
func TestGeneralFaultStaysTransient(t *testing.T) {
	for _, msg := range []string{"", "Failure", "device did not answer", "unknown method name is not the suffix here: x"} {
		f := &hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: msg}
		if !f.Transient() {
			t.Errorf("-1 %q: Transient() = false, want true", msg)
		}
	}
	var nilFault *hmrpc.Fault
	if nilFault.Transient() {
		t.Error("a nil fault reports transient")
	}
}
