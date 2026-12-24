// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpc_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
)

func TestSentinelsAreDistinct(t *testing.T) {
	all := []error{
		hmrpc.ErrAuthFailure, hmrpc.ErrPermissionDenied, hmrpc.ErrNoConnection,
		hmrpc.ErrClientException, hmrpc.ErrInternalBackendException,
		hmrpc.ErrUnsupported, hmrpc.ErrUnencodableString,
	}
	for i, a := range all {
		for j, b := range all {
			if i != j && errors.Is(a, b) {
				t.Errorf("%v matches %v", a, b)
			}
		}
	}
}

func TestReplyLostIsANoConnection(t *testing.T) {
	if !errors.Is(hmrpc.ErrReplyLost, hmrpc.ErrNoConnection) {
		t.Fatal("ErrReplyLost must match ErrNoConnection")
	}
	if errors.Is(hmrpc.ErrNoConnection, hmrpc.ErrReplyLost) {
		t.Fatal("ErrNoConnection must not match ErrReplyLost")
	}
}

func TestMalformedIsAClientException(t *testing.T) {
	if !errors.Is(hmrpc.ErrMalformed, hmrpc.ErrClientException) {
		t.Fatal("ErrMalformed must match ErrClientException")
	}
}

func TestWithContextNilStaysNil(t *testing.T) {
	if err := hmrpc.WithContext(nil, hmrpc.Context{}); err != nil {
		t.Fatalf("got %v, want nil", err)
	}
}

func TestContextErrorKeepsTheChain(t *testing.T) {
	ctx := hmrpc.Context{Protocol: hmrpc.XMLRPC, Method: "getValue", Host: "ccu:2010", Interface: "HmIP-RF"}
	err := fmt.Errorf("outer: %w", hmrpc.WithContext(hmrpc.ErrReplyLost, ctx))
	if !errors.Is(err, hmrpc.ErrNoConnection) {
		t.Fatal("sentinel lost through the context wrapper")
	}
	got, ok := hmrpc.ErrorContext(err)
	if !ok || got != ctx {
		t.Fatalf("ErrorContext = %+v, %v; want %+v", got, ok, ctx)
	}
	if want := "outer: xml-rpc getValue @ ccu:2010: reply lost: no connection"; err.Error() != want {
		t.Fatalf("Error() = %q, want %q", err.Error(), want)
	}
}

func TestErrorContextAbsent(t *testing.T) {
	if _, ok := hmrpc.ErrorContext(errors.New("plain")); ok {
		t.Fatal("found a context in a plain error")
	}
}

func TestContextString(t *testing.T) {
	cases := []struct {
		ctx  hmrpc.Context
		want string
	}{
		{hmrpc.Context{Protocol: hmrpc.XMLRPC, Method: "init", Host: "10.0.0.5:2010", Interface: "HmIP-RF"}, "[xml-rpc] init @ 10.0.0.5:2010 (HmIP-RF)"},
		{hmrpc.Context{Protocol: hmrpc.JSONRPC, Method: "Session.login", Host: "ccu:443"}, "[json-rpc] Session.login @ ccu:443"},
	}
	for _, tc := range cases {
		if got := tc.ctx.String(); got != tc.want {
			t.Errorf("String() = %q, want %q", got, tc.want)
		}
	}
	redacted := hmrpc.Context{Protocol: hmrpc.BINRPC, Method: "event", Host: "192.168.1.20:2001"}.Redacted()
	if redacted != "[bin-rpc] event @ <ip>:2001" {
		t.Errorf("Redacted() = %q", redacted)
	}
}

func TestRedact(t *testing.T) {
	cases := map[string]string{
		"no address here":                    "no address here",
		"dial 192.168.0.55:2010 refused":     "dial <ip>:2010 refused",
		"session 0123456789abcdef0123 gone":  "session <token> gone",
		"short cafe1234 stays":               "short cafe1234 stays",
		"version 3.89.14 is not an address":  "version 3.89.14 is not an address",
		"999.1.1.1 is not an address either": "999.1.1.1 is not an address either",
		"1.2.3.4567 has a fifth digit":       "1.2.3.4567 has a fifth digit",
	}
	for in, want := range cases {
		if got := hmrpc.Redact(in); got != want {
			t.Errorf("Redact(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestFaultIsAClientException(t *testing.T) {
	var err error = &hmrpc.Fault{Code: hmrpc.FaultUnknownDevice, Message: "Invalid device"}
	if !errors.Is(err, hmrpc.ErrClientException) {
		t.Fatal("a fault must match ErrClientException")
	}
	if errors.Is(err, hmrpc.ErrNoConnection) {
		t.Fatal("a fault must not match ErrNoConnection")
	}
	if want := "fault -2: Invalid device"; err.Error() != want {
		t.Fatalf("Error() = %q, want %q", err.Error(), want)
	}
}

func TestFaultCodeTransient(t *testing.T) {
	transient := map[hmrpc.FaultCode]bool{
		hmrpc.FaultGeneral:              true,
		hmrpc.FaultUnknownDevice:        false,
		hmrpc.FaultUnknownParamset:      false,
		hmrpc.FaultAddressExpected:      false,
		hmrpc.FaultInvalidParameter:     false,
		hmrpc.FaultOperationUnsupported: false,
		hmrpc.FaultUpdateNotPossible:    false,
		hmrpc.FaultDutyCycle:            true,
		hmrpc.FaultDeviceOutOfRange:     true,
		hmrpc.FaultTransmissionPending:  true,
		-99:                             false,
	}
	for code, want := range transient {
		if got := code.Transient(); got != want {
			t.Errorf("FaultCode(%d).Transient() = %v, want %v", int(code), got, want)
		}
	}
}

func TestFaultFrom(t *testing.T) {
	orig := &hmrpc.Fault{Code: hmrpc.FaultTransmissionPending, Message: "pending"}
	if got := hmrpc.FaultFrom(fmt.Errorf("wrapped: %w", orig)); got != orig {
		t.Fatalf("FaultFrom did not pass the typed fault through: %+v", got)
	}
	got := hmrpc.FaultFrom(errors.New("boom"))
	if got.Code != hmrpc.FaultGeneral || got.Message != "boom" {
		t.Fatalf("FaultFrom(plain) = %+v", got)
	}
}

func TestNopObserver(t *testing.T) {
	var o hmrpc.Observer = hmrpc.NopObserver{}
	span := o.Start(context.Background(), hmrpc.Context{})
	o.End(span, hmrpc.Result{})
	if span != nil {
		t.Fatalf("NopObserver span = %v, want nil", span)
	}
}
