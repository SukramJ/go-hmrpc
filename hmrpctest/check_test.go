// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpctest_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/hmrpctest"
	"sukramj.dev/go-hmrpc/value"
)

// fakeProcess answers each method from a table; a missing method faults.
type fakeProcess map[string]func(params []value.Value) (value.Value, error)

func (f fakeProcess) Call(_ context.Context, method string, params ...value.Value) (value.Value, error) {
	if h, ok := f[method]; ok {
		return h(params)
	}
	return nil, &hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: "unknown method"}
}

func desc(addr, typ string) value.Value {
	return value.Struct{Members: []value.Member{{Name: "ADDRESS", Value: value.String(addr)}, {Name: "TYPE", Value: value.String(typ)}}}
}

func goodProcess() fakeProcess {
	var names value.Array
	for _, m := range hmrpc.Methods() {
		if m.ServedBy(hmrpc.ProcBidCosWired) {
			names = append(names, value.String(m.Name))
		}
	}
	return fakeProcess{
		"system.listMethods": func([]value.Value) (value.Value, error) { return names, nil },
		"listDevices": func([]value.Value) (value.Value, error) {
			return value.Array{desc("DEV0000001", "HMW-IO-12-Sw7-DR"), desc("DEV0000001:1", "KEY")}, nil
		},
		"getDeviceDescription": func(p []value.Value) (value.Value, error) { return desc(string(p[0].(value.String)), "X"), nil },
		"getParamsetDescription": func([]value.Value) (value.Value, error) {
			return value.Struct{Members: []value.Member{{Name: "PRESS_SHORT", Value: value.Struct{Members: []value.Member{
				{Name: "TYPE", Value: value.String("ACTION")}, {Name: "OPERATIONS", Value: value.Int(6)},
			}}}}}, nil
		},
		"getValue": func([]value.Value) (value.Value, error) {
			return nil, &hmrpc.Fault{Code: hmrpc.FaultUnknownDevice, Message: "Unknown instance"}
		},
	}
}

func TestCheckAcceptsAConformingProcess(t *testing.T) {
	if errs := hmrpctest.Check(context.Background(), goodProcess(), hmrpc.ProcBidCosWired); len(errs) != 0 {
		t.Fatal(errs)
	}
}

func TestCheckReportsEachViolation(t *testing.T) {
	broken := errors.New("broken")
	for name, c := range map[string]struct {
		method string
		fn     func([]value.Value) (value.Value, error)
		want   string
	}{
		"listMethods fails":      {"system.listMethods", func([]value.Value) (value.Value, error) { return nil, broken }, "system.listMethods: broken"},
		"listMethods not names":  {"system.listMethods", func([]value.Value) (value.Value, error) { return value.Int(1), nil }, "system.listMethods"},
		"listMethods incomplete": {"system.listMethods", func([]value.Value) (value.Value, error) { return value.Array{value.String("getValue")}, nil }, "does not list"},
		"listDevices fails":      {"listDevices", func([]value.Value) (value.Value, error) { return nil, broken }, "listDevices: broken"},
		"listDevices not array":  {"listDevices", func([]value.Value) (value.Value, error) { return value.Int(1), nil }, "listDevices"},
		"no ADDRESS":             {"listDevices", func([]value.Value) (value.Value, error) { return value.Array{value.Struct{}}, nil }, "description 0"},
		"no TYPE": {"listDevices", func([]value.Value) (value.Value, error) {
			return value.Array{value.Struct{Members: []value.Member{{Name: "ADDRESS", Value: value.String("A")}}}}, nil
		}, "listDevices: A"},
		"wrong device described": {"getDeviceDescription", func([]value.Value) (value.Value, error) { return desc("OTHER", "X"), nil }, "asked for"},
		"description fails":      {"getDeviceDescription", func([]value.Value) (value.Value, error) { return nil, broken }, "getDeviceDescription: broken"},
		"paramsets fail":         {"getParamsetDescription", func([]value.Value) (value.Value, error) { return nil, broken }, "getParamsetDescription: broken"},
		"paramsets not struct":   {"getParamsetDescription", func([]value.Value) (value.Value, error) { return value.Int(1), nil }, "getParamsetDescription"},
		"parameter without TYPE": {"getParamsetDescription", func([]value.Value) (value.Value, error) {
			return value.Struct{Members: []value.Member{{Name: "P", Value: value.Struct{}}}}, nil
		}, "getParamsetDescription: P"},
		"parameter without OPERATIONS": {"getParamsetDescription", func([]value.Value) (value.Value, error) {
			return value.Struct{Members: []value.Member{{Name: "P", Value: value.Struct{Members: []value.Member{{Name: "TYPE", Value: value.String("BOOL")}}}}}}, nil
		}, "getParamsetDescription: P"},
		"unknown device answered":    {"getValue", func([]value.Value) (value.Value, error) { return value.Int(0), nil }, "without a fault"},
		"unknown device other fault": {"getValue", func([]value.Value) (value.Value, error) { return nil, broken }, "want fault"},
	} {
		p := goodProcess()
		p[c.method] = c.fn
		errs := hmrpctest.Check(context.Background(), p, hmrpc.ProcBidCosWired)
		if len(errs) == 0 || !strings.Contains(errors.Join(errs...).Error(), c.want) {
			t.Errorf("%s: errs = %v, want %q", name, errs, c.want)
		}
	}
}

func TestCheckVirtualDevicesAnswersAnUnknownDevice(t *testing.T) {
	p := goodProcess()
	p["system.listMethods"] = func([]value.Value) (value.Value, error) { return value.Array{}, nil }
	p["getValue"] = func([]value.Value) (value.Value, error) { return value.Int(0), nil }
	errs := hmrpctest.Check(context.Background(), p, hmrpc.ProcVirtualDevices)
	for _, err := range errs {
		if strings.Contains(err.Error(), "unknown device") {
			t.Fatal(err)
		}
	}
}

func TestCheckPartialAcceptsASubsetAndRefusesAForeignMethod(t *testing.T) {
	t.Parallel()
	p := goodProcess()
	p["system.listMethods"] = func([]value.Value) (value.Value, error) {
		return value.Array{value.String("getValue")}, nil
	}
	if errs := hmrpctest.Check(context.Background(), p, hmrpc.ProcBidCosWired, hmrpctest.Partial()); len(errs) != 0 {
		t.Fatalf("a subset failed the partial check: %v", errs)
	}
	p["system.listMethods"] = func([]value.Value) (value.Value, error) {
		return value.Array{value.String("getValue"), value.String("inventedMethod")}, nil
	}
	errs := hmrpctest.Check(context.Background(), p, hmrpc.ProcBidCosWired, hmrpctest.Partial())
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "lists inventedMethod") {
		t.Fatalf("errs = %v; want one naming inventedMethod", errs)
	}
	if errs := hmrpctest.Check(context.Background(), p, hmrpc.ProcBidCosWired, hmrpctest.Partial("inventedMethod")); len(errs) != 0 {
		t.Fatalf("a declared extension failed the partial check: %v", errs)
	}
}
