// SPDX-License-Identifier: MIT
// Copyright (C) 2026 SukramJ.

package hmrpctest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// UnknownAddress is the channel address the checks ask about when they
// test the answer for a device that does not exist.
const UnknownAddress = "XXX0000000:1"

// Conformance runs [Check] and reports every violation as a test error.
func Conformance(t *testing.T, c hmrpc.Caller, p hmrpc.Process) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	for _, err := range Check(ctx, c, p) {
		t.Error(err)
	}
}

// Check verifies, read-only, the contract of the CCU interface process p
// (one of the hmrpc.Proc* values) through c, and returns each violation.
// It sends only reads: system.listMethods, listDevices,
// getDeviceDescription, getParamsetDescription and getValue on
// [UnknownAddress]. It runs against a live CCU, a simulator, or a server
// from [NewFixtureServer].
func Check(ctx context.Context, c hmrpc.Caller, p hmrpc.Process) []error {
	var errs []error
	fail := func(check string, err error) { errs = append(errs, fmt.Errorf("%s: %w", check, err)) }

	if err := checkListMethods(ctx, c, p); err != nil {
		fail("system.listMethods", err)
	}
	device, channel, err := checkListDevices(ctx, c)
	if err != nil {
		fail("listDevices", err)
	}
	if device != "" {
		v, err := c.Call(ctx, "getDeviceDescription", value.String(device))
		if err == nil {
			var addr value.String
			if addr, err = value.Field[value.String](v, "ADDRESS"); err == nil && string(addr) != device {
				err = fmt.Errorf("describes %q, asked for %q", addr, device)
			}
		}
		if err != nil {
			fail("getDeviceDescription", err)
		}
	}
	if channel != "" {
		if err := checkParamsetDescription(ctx, c, channel); err != nil {
			fail("getParamsetDescription", err)
		}
	}
	if err := checkUnknownDevice(ctx, c, p); err != nil {
		fail("getValue of an unknown device", err)
	}
	return errs
}

func checkListMethods(ctx context.Context, c hmrpc.Caller, p hmrpc.Process) error {
	v, err := c.Call(ctx, "system.listMethods")
	if err != nil {
		return err
	}
	names, err := value.AsStrings(v)
	if err != nil {
		return err
	}
	var missing []string
	for _, m := range hmrpc.Methods() {
		// system.multicall is not always listed by the processes that
		// answer it.
		if m.ServedBy(p) && m.Name != "system.multicall" && !slices.Contains(names, m.Name) {
			missing = append(missing, m.Name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("does not list %s", strings.Join(missing, ", "))
	}
	return nil
}

// checkListDevices returns the first device and the first channel 1 of
// the list.
func checkListDevices(ctx context.Context, c hmrpc.Caller) (device, channel string, err error) {
	v, err := c.Call(ctx, "listDevices")
	if err != nil {
		return "", "", err
	}
	descs, err := value.AsArray(v)
	if err != nil {
		return "", "", err
	}
	for i, d := range descs {
		addr, err := value.Field[value.String](d, "ADDRESS")
		if err != nil {
			return "", "", fmt.Errorf("description %d: %w", i, err)
		}
		if _, err := value.Field[value.String](d, "TYPE"); err != nil {
			return "", "", fmt.Errorf("%s: %w", addr, err)
		}
		a := string(addr)
		if !strings.Contains(a, ":") && device == "" {
			device = a
		}
		if strings.HasSuffix(a, ":1") && channel == "" {
			channel = a
		}
	}
	return device, channel, nil
}

func checkParamsetDescription(ctx context.Context, c hmrpc.Caller, channel string) error {
	v, err := c.Call(ctx, "getParamsetDescription", value.String(channel), value.String("VALUES"))
	if err != nil {
		return err
	}
	s, err := value.AsStruct(v)
	if err != nil {
		return err
	}
	for _, m := range s.Members {
		if _, err := value.Field[value.String](m.Value, "TYPE"); err != nil {
			return fmt.Errorf("%s: %w", m.Name, err)
		}
		if _, err := value.Field[value.Int](m.Value, "OPERATIONS"); err != nil {
			return fmt.Errorf("%s: %w", m.Name, err)
		}
	}
	return nil
}

func checkUnknownDevice(ctx context.Context, c hmrpc.Caller, p hmrpc.Process) error {
	_, err := c.Call(ctx, "getValue", value.String(UnknownAddress), value.String("STATE"))
	if p == hmrpc.ProcVirtualDevices {
		// VirtualDevices answers 0 instead of a fault; see the
		// fault_unknown_device fixture of that target.
		return err
	}
	if err == nil {
		return fmt.Errorf("answered without a fault, want fault %d", hmrpc.FaultUnknownDevice)
	}
	if f, ok := errors.AsType[*hmrpc.Fault](err); !ok || f.Code != hmrpc.FaultUnknownDevice {
		return fmt.Errorf("got %w, want fault %d", err, hmrpc.FaultUnknownDevice)
	}
	return nil
}
