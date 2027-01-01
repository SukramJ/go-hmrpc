// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver

import (
	"context"
	"fmt"
	"log/slog"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/internal/batch"
	"sukramj.dev/go-hmrpc/internal/clip"
	"sukramj.dev/go-hmrpc/value"
)

// introspectionMethods are the system methods that carry no interface id.
// The callback method set is the same for every handler, so a mux over a
// handler that does nothing answers them for every route.
var introspectionMethods = map[string]bool{
	"system.listMethods":     true,
	"system.methodHelp":      true,
	"system.methodSignature": true,
}

// binrpcRouter is the [hmrpc.Handler] of the BIN-RPC listener: it routes
// every call by the interface id in its first argument.
type binrpcRouter struct {
	r          *Receiver
	introspect *hmrpc.Mux
}

func newBINRPCRouter(r *Receiver) *binrpcRouter {
	return &binrpcRouter{r: r, introspect: callback.NewMux(callback.Unimplemented{})}
}

// ServeRPC implements [hmrpc.Handler]. A system.multicall is unwrapped
// first, because the batch carries the interface id inside each sub-call,
// not as its own first argument. CUxD reports its events this way
// (hmrpctest/golden/callback-binrpc/CUxD).
func (b *binrpcRouter) ServeRPC(ctx context.Context, method string, params []value.Value) (value.Value, error) {
	// One receipt per request; the sub-calls of a multicall come back
	// through here with it already stamped.
	ctx = hmrpc.StampReceipt(ctx, b.r.nextBatch)
	if method == "system.multicall" {
		return b.multicall(ctx, params)
	}
	if introspectionMethods[method] {
		// rfd and hs485d name the client they ask; its handler may want to
		// know ([callback.MethodLister]).
		if len(params) > 0 {
			if id, err := value.AsString(params[0]); err == nil {
				b.r.mu.RLock()
				rt := b.r.binrpcRoutes[id]
				b.r.mu.RUnlock()
				if rt != nil {
					return rt.ServeRPC(ctx, method, params)
				}
			}
		}
		return b.introspect.ServeRPC(ctx, method, params)
	}
	b.r.binrpcCalls.Add(1)
	if len(params) == 0 {
		b.r.binrpcUnroutable.Add(1)
		return nil, fmt.Errorf("binrpc %s: missing interface_id param", clip.Name(method))
	}
	id, err := value.AsString(params[0])
	if err != nil {
		b.r.binrpcUnroutable.Add(1)
		return nil, fmt.Errorf("binrpc %s: first arg must be interface_id: %w", clip.Name(method), err)
	}
	b.r.mu.RLock()
	rt := b.r.binrpcRoutes[id]
	b.r.mu.RUnlock()
	if rt == nil {
		b.r.binrpcUnroutable.Add(1)
		return nil, fmt.Errorf("binrpc %s: %w: %s", clip.Name(method), ErrNoRoute, clip.Name(id))
	}
	return rt.ServeRPC(ctx, method, params)
}

// multicall serves a system.multicall envelope: each sub-call is routed on
// its own, and the answer holds per sub-call a one-element array with its
// result or a fault struct, so one failed sub-call does not discard the
// batch. A void result is answered true, not nil, as [hmrpc.Mux] does. A
// malformed envelope or entry faults the whole batch, and so does an answer
// that grows beyond what a BIN-RPC message holds; the sub-calls after that
// point do not run. However many sub-calls fail, one record is logged per
// request.
func (b *binrpcRouter) multicall(ctx context.Context, params []value.Value) (value.Value, error) {
	if len(params) != 1 {
		return nil, fmt.Errorf("binrpc system.multicall: expected 1 param, got %d", len(params))
	}
	calls, err := value.AsArray(params[0])
	if err != nil {
		return nil, fmt.Errorf("binrpc system.multicall: %w", err)
	}
	ctx, run, outer := batch.Start(ctx, binrpc.MaxMessageSize)
	if outer {
		defer b.logFailures(run)
	}
	results := make(value.Array, 0, len(calls))
	for i, c := range calls {
		method, sub, err := multicallEntry(c)
		if err != nil {
			return nil, fmt.Errorf("binrpc system.multicall call %d: %w", i, err)
		}
		res, err := b.ServeRPC(ctx, method, sub)
		var (
			entry value.Value
			f     *hmrpc.Fault
		)
		if err != nil {
			f = hmrpc.FaultFrom(err)
			entry = value.Struct{Members: []value.Member{
				{Name: "faultCode", Value: value.Int(int32(f.Code))}, //nolint:gosec // fault codes are int32 on the wire
				{Name: "faultString", Value: value.String(f.Message)},
			}}
		} else {
			if _, isNil := res.(value.Nil); isNil || res == nil {
				res = value.Bool(true)
			}
			entry = value.Array{res}
		}
		if err := run.Add(method, entry); err != nil {
			return nil, fmt.Errorf("binrpc %w", err)
		}
		if f != nil {
			run.Fail(batch.Failure{Method: clip.Name(method), Index: i, Code: int(f.Code), Message: clip.Message(f.Message)})
		}
		results = append(results, entry)
	}
	return results, nil
}

// logFailures logs the failed sub-calls of a request in one record: how many
// of how many failed, and the first of them.
func (b *binrpcRouter) logFailures(run *batch.Run) {
	calls, failed, first := run.Summary()
	if failed == 0 {
		return
	}
	b.r.repeats.Log(slog.LevelWarn, "sub-calls "+first.Method+" "+first.Message, "receiver: binrpc multicall sub-calls failed",
		slog.Int("failed", failed),
		slog.Int("calls", calls),
		slog.String("method", first.Method),
		slog.Int("index", first.Index),
		slog.Int("code", first.Code),
		slog.String("message", first.Message))
}

// multicallEntry reads one {methodName, params} struct. methodName is
// required; a missing params member reads as no parameters.
func multicallEntry(v value.Value) (string, []value.Value, error) {
	st, err := value.AsStruct(v)
	if err != nil {
		return "", nil, err
	}
	var (
		method   string
		params   []value.Value
		haveName bool
	)
	for _, m := range st.Members {
		switch m.Name {
		case "methodName":
			if method, err = value.AsString(m.Value); err != nil {
				return "", nil, fmt.Errorf("methodName: %w", err)
			}
			haveName = true
		case "params":
			if params, err = value.AsArray(m.Value); err != nil {
				return "", nil, fmt.Errorf("params: %w", err)
			}
		}
	}
	if !haveName {
		return "", nil, fmt.Errorf("missing methodName")
	}
	return method, params, nil
}
