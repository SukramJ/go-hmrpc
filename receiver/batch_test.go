// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver_test

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/receiver"
	"sukramj.dev/go-hmrpc/value"
)

// subCalls returns n entries of a system.multicall that call method.
func subCalls(n int, method string, params ...value.Value) value.Array {
	out := make(value.Array, n)
	for i := range out {
		out[i] = value.Struct{Members: []value.Member{
			{Name: "methodName", Value: value.String(method)},
			{Name: "params", Value: value.Array(params)},
		}}
	}
	return out
}

// TestBINRPCMulticallLogsOneLineForAllFailures sends batches in which every
// sub-call fails, flat and nested: one record names how many failed and the
// first of them.
func TestBINRPCMulticallLogsOneLineForAllFailures(t *testing.T) {
	flat := subCalls(3000, "event", value.String("nobody"))
	for _, tc := range []struct {
		name          string
		batch         value.Array
		failed, calls int
	}{
		{"flat", flat, 3000, 3000},
		{"nested", subCalls(100, "system.multicall", subCalls(30, "event", value.String("nobody"))), 3000, 3100},
		{"one of many", append(subCalls(5, "system.listMethods"), flat[0]), 1, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := &recordLog{}
			r := start(t, receiver.Config{BINRPC: local(), Logger: slog.New(log)})
			res, err := binClient(t, r).Call(context.Background(), "system.multicall", tc.batch)
			if err != nil {
				t.Fatal(err)
			}
			if arr, _ := value.AsArray(res); len(arr) != len(tc.batch) {
				t.Errorf("%d results for %d sub-calls", len(arr), len(tc.batch))
			}
			records := log.at(slog.LevelDebug)
			if len(records) != 1 {
				t.Fatalf("%d log records, want 1", len(records))
			}
			a := attrs(records[0])
			if records[0].Level != slog.LevelWarn || a["failed"] != strconv.Itoa(tc.failed) || a["calls"] != strconv.Itoa(tc.calls) {
				t.Errorf("level %v, %v; want warn, %d of %d failed", records[0].Level, a, tc.failed, tc.calls)
			}
			if a["method"] != "event" || a["code"] != "-1" || !strings.Contains(a["message"], "no route registered: nobody") {
				t.Errorf("first failure %v", a)
			}
		})
	}
}

// inventory answers listDevices with a fixed list and counts the calls.
type inventory struct {
	rec
	calls atomic.Int64
}

func (i *inventory) ListDevices(context.Context, string) ([]value.Value, error) {
	i.calls.Add(1)
	return []value.Value{value.String(strings.Repeat("x", 100_000))}, nil
}

// TestMulticallStopsAtTheAnswerLimit asks for the same list so often that the
// answer would exceed what either protocol's client accepts: the batch is
// answered with one fault, and the sub-calls behind the limit do not run.
func TestMulticallStopsAtTheAnswerLimit(t *testing.T) {
	const limit = 10 << 20
	list := subCalls(1000, "listDevices", value.String("id"))
	for _, tc := range []struct {
		name  string
		batch value.Array
	}{
		{"flat", list},
		{"nested", subCalls(10, "system.multicall", list[:100])},
	} {
		h := &inventory{}
		r := start(t, receiver.Config{BINRPC: local(), XMLRPC: local()})
		if err := r.RegisterBINRPC("id", h); err != nil {
			t.Fatal(err)
		}
		if err := r.Register("id", h); err != nil {
			t.Fatal(err)
		}
		for proto, c := range map[string]hmrpc.Caller{"binrpc": binClient(t, r), "xmlrpc": xmlClient(t, r, "id")} {
			t.Run(tc.name+" "+proto, func(t *testing.T) {
				h.calls.Store(0)
				_, err := c.Call(context.Background(), "system.multicall", tc.batch)
				f, ok := errors.AsType[*hmrpc.Fault](err)
				if !ok || f.Code != hmrpc.FaultGeneral || !strings.Contains(f.Message, "exceeds 10485760 bytes") {
					t.Errorf("%v, want fault -1 naming the limit", err)
				}
				if n := h.calls.Load(); n > limit/100_000+1 {
					t.Errorf("%d sub-calls ran", n)
				}
			})
		}
	}
}
