// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"errors"
	"fmt"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/occulited"
)

func TestParseTierFault(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		msg, method, scope string
		ok                 bool
	}{
		{"not permitted: setValue needs rpc:operate", "setValue", "rpc:operate", true},
		{"not permitted: system.multicall needs rpc:admin", "system.multicall", "rpc:admin", true},
		{"not permitted: setValue needs power", "", "", false},
		{"not permitted: needs rpc:read", "", "", false},
		{"forbidden: setValue requires rpc:operate", "", "", false},
		{"not permitted: set Value needs rpc:operate", "", "", false},
		// " needs " at position 0 of the remainder leaves no method.
		{"not permitted:  needs rpc:read", "", "", false},
		// " needs " at the very end leaves an empty scope.
		{"not permitted: setValue needs ", "", "", false},
		// The last " needs " splits; the method then carries a space.
		{"not permitted: a needs b needs rpc:read", "", "", false},
		{"not permitted: a.needs needs rpc:read", "a.needs", "rpc:read", true},
		{"not permitted: setValue needs rpc:", "", "", false},
	} {
		m, s, ok := occulited.ParseTierFault(tc.msg)
		if m != tc.method || s != tc.scope || ok != tc.ok {
			t.Errorf("%q → %q %q %v", tc.msg, m, s, ok)
		}
	}
}

func TestClassifyFaultLeavesOtherErrorsAlone(t *testing.T) {
	t.Parallel()
	plain := errors.New("dial tcp: refused")
	if got := occulited.ClassifyFault(plain); got != plain { //nolint:errorlint // identity is the assertion
		t.Errorf("plain error rewritten: %v", got)
	}
	other := fmt.Errorf("wrapped: %w", &hmrpc.Fault{Code: hmrpc.FaultUnknownDevice, Message: "Invalid device"})
	if got := occulited.ClassifyFault(other); got != other { //nolint:errorlint // identity is the assertion
		t.Errorf("interface process fault rewritten: %v", got)
	}
	general := &hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: "Failure"}
	if got := occulited.ClassifyFault(general); got != error(general) { //nolint:errorlint // identity is the assertion
		t.Errorf("a code -1 fault of the interface process rewritten: %v", got)
	}
	if occulited.ClassifyFault(nil) != nil {
		t.Error("nil rewritten")
	}
	if occulited.IsInitRefusal(plain) {
		t.Error("plain error is an init refusal")
	}
}

// TestInitRefusalIsRecognised classifies the proxy's init refusal, as the
// fault an XML-RPC client decodes from it, alone and wrapped.
func TestInitRefusalIsRecognised(t *testing.T) {
	t.Parallel()
	fault := &hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: occulited.InitRefusalText}
	for _, err := range []error{fault, fmt.Errorf("multicall: %w", fault)} {
		if !occulited.IsInitRefusal(err) {
			t.Errorf("%v not an init refusal", err)
		}
		got := occulited.ClassifyFault(err)
		if !errors.Is(got, occulited.ErrInitRefused) || !errors.Is(got, hmrpc.ErrClientException) {
			t.Errorf("ClassifyFault(%v) = %v", err, got)
		}
		if again := occulited.ClassifyFault(got); again != got { //nolint:errorlint // identity is the assertion
			t.Errorf("a classified refusal was wrapped again: %v", again)
		}
	}
	other := &hmrpc.Fault{Code: hmrpc.FaultUnknownDevice, Message: occulited.InitRefusalText}
	if occulited.IsInitRefusal(other) {
		t.Error("the refusal text under another code is an init refusal")
	}
}

// TestTierRefusalBecomesAMissingScope: the proxy's tier refusal classifies
// as a missing scope naming the method, keeps the fault in the chain, and
// is final (a permission denial).
func TestTierRefusalBecomesAMissingScope(t *testing.T) {
	t.Parallel()
	fault := &hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: "not permitted: setValue needs rpc:operate"}
	err := occulited.ClassifyFault(fault)
	var sm *occulited.ScopeMissingError
	if !errors.As(err, &sm) || sm.Scope != "rpc:operate" || sm.Operation != "setValue" {
		t.Fatalf("ClassifyFault = %v, want ScopeMissing(rpc:operate)", err)
	}
	var f *hmrpc.Fault
	if !errors.As(err, &f) || f != fault || !errors.Is(err, hmrpc.ErrPermissionDenied) {
		t.Errorf("fault not kept in the chain or not final: %v", err)
	}
	if again := occulited.ClassifyFault(err); again != err { //nolint:errorlint // identity is the assertion
		t.Errorf("a classified refusal was wrapped again: %v", again)
	}
	if sm.Error() != "setValue: credential lacks scope rpc:operate" {
		t.Errorf("message %q", sm.Error())
	}
}
