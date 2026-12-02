// SPDX-License-Identifier: MIT
// Copyright (C) 2026 SukramJ.

package hmrpctest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// UnknownAddress is the channel address the conformance suite asks about
// when it checks the answer for a device that does not exist.
const UnknownAddress = "XXX0000000:1"

// Conformance runs read-only checks of the CCU interface-process contract
// against c, which talks to the process p (one of the hmrpc.Proc*
// values). It sends only reads: system.listMethods, listDevices,
// getDeviceDescription, getParamsetDescription and getValue on
// [UnknownAddress]. It runs against a live CCU, a simulator, or a server
// from [NewFixtureServer].
func Conformance(t *testing.T, c hmrpc.Caller, p hmrpc.Process) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	t.Run("listMethods names the catalogue's methods for the process", func(t *testing.T) {
		v, err := c.Call(ctx, "system.listMethods")
		if err != nil {
			t.Fatal(err)
		}
		names, err := value.AsStrings(v)
		if err != nil {
			t.Fatalf("not a list of names: %v", err)
		}
		for _, m := range hmrpc.Methods() {
			// system.multicall is not always listed by the processes that
			// answer it.
			if m.ServedBy(p) && m.Name != "system.multicall" && !slices.Contains(names, m.Name) {
				t.Errorf("%s is not listed", m.Name)
			}
		}
	})

	var device, channel string
	t.Run("listDevices answers device and channel descriptions", func(t *testing.T) {
		v, err := c.Call(ctx, "listDevices")
		if err != nil {
			t.Fatal(err)
		}
		descs, err := value.AsArray(v)
		if err != nil {
			t.Fatalf("not an array: %v", err)
		}
		for i, d := range descs {
			addr, err := value.Field[value.String](d, "ADDRESS")
			if err != nil {
				t.Fatalf("description %d: %v", i, err)
			}
			if _, err := value.Field[value.String](d, "TYPE"); err != nil {
				t.Fatalf("%s: %v", addr, err)
			}
			a := string(addr)
			if !strings.Contains(a, ":") && device == "" {
				device = a
			}
			if strings.HasSuffix(a, ":1") && channel == "" {
				channel = a
			}
		}
	})

	t.Run("getDeviceDescription describes the requested device", func(t *testing.T) {
		if device == "" {
			t.Skip("no device")
		}
		v, err := c.Call(ctx, "getDeviceDescription", value.String(device))
		if err != nil {
			t.Fatal(err)
		}
		if addr, err := value.Field[value.String](v, "ADDRESS"); err != nil || string(addr) != device {
			t.Fatalf("ADDRESS = %q, %v; want %q", addr, err, device)
		}
	})

	t.Run("getParamsetDescription describes each parameter", func(t *testing.T) {
		if channel == "" {
			t.Skip("no channel")
		}
		v, err := c.Call(ctx, "getParamsetDescription", value.String(channel), value.String("VALUES"))
		if err != nil {
			t.Fatal(err)
		}
		s, err := value.AsStruct(v)
		if err != nil {
			t.Fatalf("not a struct: %v", err)
		}
		for _, m := range s.Members {
			if _, err := value.Field[value.String](m.Value, "TYPE"); err != nil {
				t.Errorf("%s: %v", m.Name, err)
			}
			if _, err := value.Field[value.Int](m.Value, "OPERATIONS"); err != nil {
				t.Errorf("%s: %v", m.Name, err)
			}
		}
	})

	t.Run("an unknown device is answered as the process does", func(t *testing.T) {
		_, err := c.Call(ctx, "getValue", value.String(UnknownAddress), value.String("STATE"))
		if p == hmrpc.ProcVirtualDevices {
			// VirtualDevices answers 0 instead of a fault; see the
			// fault_unknown_device fixture of that target.
			if err != nil {
				t.Fatalf("err = %v, want an answer", err)
			}
			return
		}
		f, ok := errors.AsType[*hmrpc.Fault](err)
		if !ok || f.Code != hmrpc.FaultUnknownDevice {
			t.Fatalf("err = %v, want fault %d", err, hmrpc.FaultUnknownDevice)
		}
	})
}
