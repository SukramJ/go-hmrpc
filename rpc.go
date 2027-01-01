// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpc

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"

	"sukramj.dev/go-hmrpc/internal/batch"
	"sukramj.dev/go-hmrpc/internal/clip"
	"sukramj.dev/go-hmrpc/value"
)

// Caller sends one RPC call and returns its result. The XML-RPC and BIN-RPC
// clients implement it; everything built on top of a transport (the typed
// interface-process methods, [Multicall]) takes a Caller, so it works over
// either protocol.
type Caller interface {
	Call(ctx context.Context, method string, params ...value.Value) (value.Value, error)
}

// Handler serves RPC calls. The XML-RPC and BIN-RPC servers dispatch every
// decoded call to one Handler; an error becomes a fault through [FaultFrom].
type Handler interface {
	ServeRPC(ctx context.Context, method string, params []value.Value) (value.Value, error)
}

// HandlerFunc adapts a function to [Handler].
type HandlerFunc func(ctx context.Context, method string, params []value.Value) (value.Value, error)

// ServeRPC implements [Handler].
func (f HandlerFunc) ServeRPC(ctx context.Context, method string, params []value.Value) (value.Value, error) {
	return f(ctx, method, params)
}

// ErrDropConnection makes the XML-RPC and BIN-RPC servers close the
// connection without an answer when a [Handler] returns it, wrapped or not. The
// remote sees its call sent and the reply lost, as when the serving
// process dies mid-call; a simulator returns it to inject that failure. A
// [Mux] multicall whose sub-call returns it drops the whole batch.
var ErrDropConnection = errors.New("hmrpc: drop connection")

// MethodFunc serves one method of a [Mux].
type MethodFunc func(ctx context.Context, params []value.Value) (value.Value, error)

// FaultMethodNotFound is the code a [Mux] answers an unknown method with,
// the value the XML-RPC convention for fault codes gives it. rfd and hs485d do
// not branch on it: they only test whether the answer is a fault
// (OpenCCU-Base src/libhsscomm/HSSManager.cpp:132-139).
const FaultMethodNotFound FaultCode = -32601

// DefaultBatchAnswerLimit bounds the answer of one system.multicall a [Mux]
// serves, in bytes of its BIN-RPC encoding. It is the size a BIN-RPC message
// may have (binrpc.MaxMessageSize) and the largest answer the XML-RPC client
// accepts by default (xmlrpc.DefaultResponseLimit).
const DefaultBatchAnswerLimit int64 = 10 * 1024 * 1024

// Mux is a [Handler] that dispatches by method name. A new Mux serves the
// introspection methods system.listMethods, system.methodHelp and
// system.methodSignature, and system.multicall, which runs each sub-call
// through the Mux itself. A request that arrives without a receipt
// ([WithReceipt]) is stamped with one before it is dispatched, so the
// sub-calls of a system.multicall share it. Safe for concurrent use.
type Mux struct {
	mu       sync.RWMutex
	methods  map[string]MethodFunc
	fallback Handler
	batches  atomic.Uint64
	// answerLimit bounds the answer of a system.multicall; zero means
	// [DefaultBatchAnswerLimit].
	answerLimit atomic.Int64
	onPanic     atomic.Pointer[PanicFunc]
}

// PanicFunc hears of a panic in a method of a [Mux]: the method, the
// recovered value and the stack of the panic.
type PanicFunc func(method string, v any, stack []byte)

// OnPanic makes the mux answer a method that panics with one [FaultGeneral]
// and report the panic to f. In a system.multicall only that sub-call fails,
// and those after it still run. Without it, or with nil, a panic reaches the
// server, and the rest of the batch is lost. A panic with
// [http.ErrAbortHandler] is never recovered.
func (m *Mux) OnPanic(f PanicFunc) {
	if f == nil {
		m.onPanic.Store(nil)
		return
	}
	m.onPanic.Store(&f)
}

// NewMux returns a Mux with the system methods registered.
func NewMux() *Mux {
	m := &Mux{methods: make(map[string]MethodFunc)}
	m.methods["system.listMethods"] = m.listMethods
	m.methods["system.methodHelp"] = func(context.Context, []value.Value) (value.Value, error) {
		return value.String(""), nil
	}
	m.methods["system.methodSignature"] = func(context.Context, []value.Value) (value.Value, error) {
		return value.Array{value.String("undef")}, nil
	}
	m.methods["system.multicall"] = m.multicall
	return m
}

// Handle registers fn for method, replacing an earlier registration. It
// panics on an empty name or a nil fn, both programming errors.
func (m *Mux) Handle(method string, fn MethodFunc) {
	if method == "" {
		panic("hmrpc: Mux.Handle with an empty method name")
	}
	if fn == nil {
		panic("hmrpc: Mux.Handle with a nil MethodFunc")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.methods[method] = fn
}

// HandleFallback serves every method without a registration. Without a
// fallback, such a method is answered with [FaultMethodNotFound].
func (m *Mux) HandleFallback(h Handler) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fallback = h
}

// SetBatchAnswerLimit bounds the answer of one system.multicall in bytes,
// counted in the BIN-RPC encoding while the answer is built; zero or less
// restores [DefaultBatchAnswerLimit]. A batch whose answer grows larger is
// answered with one [FaultGeneral], and its remaining sub-calls do not run.
// A system.multicall inside a batch counts toward the limit of the outer one.
// The number of sub-calls has no limit of its own; the request limit of the
// server bounds it.
func (m *Mux) SetBatchAnswerLimit(n int64) { m.answerLimit.Store(max(n, 0)) }

// Methods returns the registered method names, sorted.
func (m *Mux) Methods() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.methods))
	for n := range m.methods {
		out = append(out, n)
	}
	slices.Sort(out)
	return out
}

// ServeRPC implements [Handler].
func (m *Mux) ServeRPC(ctx context.Context, method string, params []value.Value) (result value.Value, err error) {
	if f := m.onPanic.Load(); f != nil {
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			if v == http.ErrAbortHandler { //nolint:errorlint // the sentinel panics as itself
				panic(v)
			}
			(*f)(method, v, debug.Stack())
			result, err = nil, &Fault{Code: FaultGeneral, Message: "internal error"}
		}()
	}
	ctx = StampReceipt(ctx, m.nextBatch)
	m.mu.RLock()
	fn, ok := m.methods[method]
	fallback := m.fallback
	m.mu.RUnlock()
	switch {
	case ok:
		return fn(ctx, params)
	case fallback != nil:
		return fallback.ServeRPC(ctx, method, params)
	default:
		return nil, &Fault{Code: FaultMethodNotFound, Message: "method not found: " + clip.Name(method)}
	}
}

func (m *Mux) nextBatch() uint64 { return m.batches.Add(1) }

func (m *Mux) listMethods(context.Context, []value.Value) (value.Value, error) {
	names := m.Methods()
	out := make(value.Array, len(names))
	for i, n := range names {
		out[i] = value.String(n)
	}
	return out, nil
}

// multicall serves system.multicall: one array of {methodName, params}
// structs in, one array out with, per sub-call, either a one-element array
// holding the result or a {faultCode, faultString} struct. The answer is
// measured as it grows ([Mux.SetBatchAnswerLimit]).
func (m *Mux) multicall(ctx context.Context, params []value.Value) (value.Value, error) {
	if len(params) != 1 {
		return nil, &Fault{Code: FaultGeneral, Message: fmt.Sprintf("system.multicall: want 1 parameter, got %d", len(params))}
	}
	calls, err := value.AsArray(params[0])
	if err != nil {
		return nil, &Fault{Code: FaultGeneral, Message: "system.multicall: " + err.Error()}
	}
	limit := m.answerLimit.Load()
	if limit == 0 {
		limit = DefaultBatchAnswerLimit
	}
	ctx, run, _ := batch.Start(ctx, limit)
	results := make(value.Array, 0, len(calls))
	for i, c := range calls {
		name, inner, err := multicallEntry(c)
		if err != nil {
			return nil, &Fault{Code: FaultGeneral, Message: fmt.Sprintf("system.multicall call %d: %v", i, err)}
		}
		res, err := m.ServeRPC(ctx, name, inner)
		if errors.Is(err, ErrDropConnection) {
			return nil, err
		}
		var entry value.Value
		if err != nil {
			entry = faultStruct(FaultFrom(err))
		} else {
			// A void sub-call answers true, never nil: on OpenCCU 3.89.14 the
			// HmIP-RF process failed a batch answered [[nil],[nil]] with
			// "Unknown type: data", and stopped calling back after three such
			// failures (openccu-loom 3d820384).
			if _, isNil := res.(value.Nil); isNil || res == nil {
				res = value.Bool(true)
			}
			entry = value.Array{res}
		}
		if err := run.Add(name, entry); err != nil {
			return nil, &Fault{Code: FaultGeneral, Message: err.Error()}
		}
		results = append(results, entry)
	}
	return results, nil
}

func multicallEntry(v value.Value) (string, []value.Value, error) {
	name, err := value.Field[value.String](v, "methodName")
	if err != nil {
		return "", nil, err
	}
	params, err := value.Field[value.Array](v, "params")
	if err != nil {
		return "", nil, err
	}
	return string(name), params, nil
}

func faultStruct(f *Fault) value.Struct {
	return value.Struct{Members: []value.Member{
		{Name: "faultCode", Value: value.Int(int32(f.Code))}, //nolint:gosec // fault codes are int32 on the wire
		{Name: "faultString", Value: value.String(f.Message)},
	}}
}

// MulticallCall is one sub-call of [Multicall].
type MulticallCall struct {
	Method string
	Params []value.Value
}

// MulticallResult is the outcome of one sub-call: Value on success, Err (a
// [*Fault]) when the remote answered that sub-call with a fault.
type MulticallResult struct {
	Value value.Value
	Err   error
}

// Multicall sends calls as one system.multicall through c and reads the
// answer in the standard form, each result wrapped in a one-element array
// and each failed sub-call a fault struct. The BidCos processes answer this
// way. The returned slice has one entry per call, in order. A transport
// failure or a fault for the whole batch is returned as the error; a fault
// for one sub-call is that entry's Err.
func Multicall(ctx context.Context, c Caller, calls []MulticallCall) ([]MulticallResult, error) {
	return multicall(ctx, c, calls, multicallResult)
}

// MulticallFlat is [Multicall] for the form the HmIP-RF and VirtualDevices
// processes answer in: each result bare, without the wrapping array. A
// struct holding exactly faultCode and faultString is read as a fault.
// HmIP-RF answers a batch in which one sub-call fails with one fault for the
// whole batch, returned as the error. The two forms cannot be told apart
// from the answer alone, since a bare result may itself be a one-element
// array, so the caller, who knows the process it calls, chooses. Witnessed
// against a live CCU; see the system.multicall fixtures under
// hmrpctest/golden/xmlrpc.
func MulticallFlat(ctx context.Context, c Caller, calls []MulticallCall) ([]MulticallResult, error) {
	return multicall(ctx, c, calls, flatResult)
}

func multicall(ctx context.Context, c Caller, calls []MulticallCall, read func(value.Value) (MulticallResult, error)) ([]MulticallResult, error) {
	entries := make(value.Array, len(calls))
	for i, call := range calls {
		params := call.Params
		if params == nil {
			params = []value.Value{}
		}
		entries[i] = value.Struct{Members: []value.Member{
			{Name: "methodName", Value: value.String(call.Method)},
			{Name: "params", Value: value.Array(params)},
		}}
	}
	res, err := c.Call(ctx, "system.multicall", entries)
	if err != nil {
		return nil, err
	}
	arr, err := value.AsArray(res)
	if err != nil {
		return nil, fmt.Errorf("system.multicall answer: %w: %w", ErrMalformed, err)
	}
	if len(arr) != len(calls) {
		return nil, fmt.Errorf("system.multicall answer: %w: %d results for %d calls", ErrMalformed, len(arr), len(calls))
	}
	out := make([]MulticallResult, len(arr))
	for i, r := range arr {
		out[i], err = read(r)
		if err != nil {
			return nil, fmt.Errorf("system.multicall result %d: %w", i, err)
		}
	}
	return out, nil
}

// flatResult reads one entry of a [MulticallFlat] answer.
func flatResult(r value.Value) (MulticallResult, error) {
	if s, ok := r.(value.Struct); ok && len(s.Members) == 2 {
		code, errC := value.Field[value.Int](s, "faultCode")
		msg, errS := value.Field[value.String](s, "faultString")
		if errC == nil && errS == nil {
			return MulticallResult{Err: &Fault{Code: FaultCode(code), Message: string(msg)}}, nil
		}
	}
	if r == nil {
		return MulticallResult{}, fmt.Errorf("%w: missing result", ErrMalformed)
	}
	return MulticallResult{Value: r}, nil
}

func multicallResult(r value.Value) (MulticallResult, error) {
	switch x := r.(type) {
	case value.Array:
		if len(x) != 1 {
			return MulticallResult{}, fmt.Errorf("%w: result array of length %d", ErrMalformed, len(x))
		}
		return MulticallResult{Value: x[0]}, nil
	case value.Struct:
		code, err := value.Field[value.Int](x, "faultCode")
		if err != nil {
			return MulticallResult{}, errors.Join(ErrMalformed, err)
		}
		msg, err := value.Field[value.String](x, "faultString")
		if err != nil {
			return MulticallResult{}, errors.Join(ErrMalformed, err)
		}
		return MulticallResult{Err: &Fault{Code: FaultCode(code), Message: string(msg)}}, nil
	default:
		return MulticallResult{}, fmt.Errorf("%w: result of kind %s", ErrMalformed, r.Kind())
	}
}
