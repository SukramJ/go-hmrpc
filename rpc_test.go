// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpc_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

func TestMuxDispatchesRegisteredMethods(t *testing.T) {
	m := hmrpc.NewMux()
	m.Handle("ping", func(_ context.Context, params []value.Value) (value.Value, error) {
		return value.Array(params), nil
	})
	got, err := m.ServeRPC(context.Background(), "ping", []value.Value{value.String("x")})
	if err != nil || !reflect.DeepEqual(got, value.Array{value.String("x")}) {
		t.Fatalf("ping = %v, %v", got, err)
	}
}

func TestMuxUnknownMethodIsAFault(t *testing.T) {
	_, err := hmrpc.NewMux().ServeRPC(context.Background(), "nope", nil)
	f, ok := errors.AsType[*hmrpc.Fault](err)
	if !ok || f.Code != hmrpc.FaultMethodNotFound || f.Message != "method not found: nope" {
		t.Fatalf("err = %v", err)
	}
}

func TestMuxFallback(t *testing.T) {
	m := hmrpc.NewMux()
	m.HandleFallback(hmrpc.HandlerFunc(func(_ context.Context, method string, _ []value.Value) (value.Value, error) {
		return value.String("fallback:" + method), nil
	}))
	got, err := m.ServeRPC(context.Background(), "anything", nil)
	if err != nil || got != value.String("fallback:anything") {
		t.Fatalf("got %v, %v", got, err)
	}
}

func TestMuxHandlePanicsOnProgrammingErrors(t *testing.T) {
	for name, fn := range map[string]func(){
		"empty name": func() {
			hmrpc.NewMux().Handle("", func(context.Context, []value.Value) (value.Value, error) { return nil, nil })
		},
		"nil func": func() { hmrpc.NewMux().Handle("x", nil) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("no panic")
				}
			}()
			fn()
		})
	}
}

func TestMuxIntrospection(t *testing.T) {
	m := hmrpc.NewMux()
	m.Handle("event", func(context.Context, []value.Value) (value.Value, error) { return nil, nil })
	ctx := context.Background()
	got, err := m.ServeRPC(ctx, "system.listMethods", nil)
	if err != nil {
		t.Fatal(err)
	}
	names, _ := value.AsStrings(got)
	want := []string{"event", "system.listMethods", "system.methodHelp", "system.methodSignature", "system.multicall"}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("listMethods = %v, want %v", names, want)
	}
	if v, _ := m.ServeRPC(ctx, "system.methodHelp", nil); v != value.String("") {
		t.Fatalf("methodHelp = %v", v)
	}
	if v, _ := m.ServeRPC(ctx, "system.methodSignature", nil); !reflect.DeepEqual(v, value.Array{value.String("undef")}) {
		t.Fatalf("methodSignature = %v", v)
	}
}

func call(method string, params ...value.Value) value.Value {
	return value.Struct{Members: []value.Member{
		{Name: "methodName", Value: value.String(method)},
		{Name: "params", Value: value.Array(params)},
	}}
}

func TestMuxMulticall(t *testing.T) {
	m := hmrpc.NewMux()
	m.Handle("event", func(context.Context, []value.Value) (value.Value, error) { return value.Nil{}, nil })
	m.Handle("void", func(context.Context, []value.Value) (value.Value, error) { return nil, nil })
	m.Handle("echo", func(_ context.Context, p []value.Value) (value.Value, error) { return p[0], nil })
	m.Handle("fail", func(context.Context, []value.Value) (value.Value, error) {
		return nil, &hmrpc.Fault{Code: hmrpc.FaultUnknownDevice, Message: "Invalid device"}
	})
	m.Handle("boom", func(context.Context, []value.Value) (value.Value, error) { return nil, errors.New("boom") })

	batch := value.Array{call("event", value.String("x")), call("void"), call("echo", value.Int(7)), call("fail"), call("boom")}
	got, err := m.ServeRPC(context.Background(), "system.multicall", []value.Value{batch})
	if err != nil {
		t.Fatal(err)
	}
	fault := func(code int32, msg string) value.Value {
		return value.Struct{Members: []value.Member{
			{Name: "faultCode", Value: value.Int(code)},
			{Name: "faultString", Value: value.String(msg)},
		}}
	}
	want := value.Array{
		value.Array{value.Bool(true)}, // a void sub-call answers true, never nil
		value.Array{value.Bool(true)},
		value.Array{value.Int(7)},
		fault(-2, "Invalid device"),
		fault(-1, "boom"),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("multicall =\n%s\nwant\n%s", value.Format(got), value.Format(want))
	}
}

func TestMuxMulticallRejectsMalformedBatches(t *testing.T) {
	m := hmrpc.NewMux()
	cases := map[string][]value.Value{
		"no parameter":      nil,
		"not an array":      {value.String("x")},
		"entry not struct":  {value.Array{value.Int(1)}},
		"no methodName":     {value.Array{value.Struct{Members: []value.Member{{Name: "params", Value: value.Array{}}}}}},
		"no params":         {value.Array{value.Struct{Members: []value.Member{{Name: "methodName", Value: value.String("x")}}}}},
		"params not array":  {value.Array{value.Struct{Members: []value.Member{{Name: "methodName", Value: value.String("x")}, {Name: "params", Value: value.Int(1)}}}}},
		"two parameters":    {value.Array{}, value.Array{}},
		"methodName an int": {value.Array{value.Struct{Members: []value.Member{{Name: "methodName", Value: value.Int(1)}}}}},
	}
	for name, params := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := m.ServeRPC(context.Background(), "system.multicall", params)
			if f, ok := errors.AsType[*hmrpc.Fault](err); !ok || f.Code != hmrpc.FaultGeneral {
				t.Fatalf("err = %v, want a general fault", err)
			}
		})
	}
}

// muxCaller lets the client-side Multicall talk to a Mux directly.
type muxCaller struct{ h hmrpc.Handler }

func (c muxCaller) Call(ctx context.Context, method string, params ...value.Value) (value.Value, error) {
	return c.h.ServeRPC(ctx, method, params)
}

func TestMulticallRoundTrip(t *testing.T) {
	m := hmrpc.NewMux()
	m.Handle("getValue", func(_ context.Context, p []value.Value) (value.Value, error) { return p[1], nil })
	m.Handle("fail", func(context.Context, []value.Value) (value.Value, error) {
		return nil, &hmrpc.Fault{Code: hmrpc.FaultInvalidParameter, Message: "Unknown parameter"}
	})
	res, err := hmrpc.Multicall(context.Background(), muxCaller{m}, []hmrpc.MulticallCall{
		{Method: "getValue", Params: []value.Value{value.String("A:1"), value.String("STATE")}},
		{Method: "fail"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res[0].Value != value.String("STATE") || res[0].Err != nil {
		t.Fatalf("result 0 = %+v", res[0])
	}
	if f, ok := errors.AsType[*hmrpc.Fault](res[1].Err); !ok || f.Code != hmrpc.FaultInvalidParameter {
		t.Fatalf("result 1 = %+v", res[1])
	}
}

type fixedCaller struct {
	v   value.Value
	err error
}

func (c fixedCaller) Call(context.Context, string, ...value.Value) (value.Value, error) {
	return c.v, c.err
}

func TestMulticallRejectsMalformedAnswers(t *testing.T) {
	one := []hmrpc.MulticallCall{{Method: "x"}}
	cases := map[string]value.Value{
		"not an array":       value.String("x"),
		"wrong count":        value.Array{},
		"result array len 2": value.Array{value.Array{value.Int(1), value.Int(2)}},
		"fault without code": value.Array{value.Struct{Members: []value.Member{{Name: "faultString", Value: value.String("x")}}}},
		"fault without text": value.Array{value.Struct{Members: []value.Member{{Name: "faultCode", Value: value.Int(-1)}}}},
		"scalar result":      value.Array{value.Int(1)},
	}
	for name, answer := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := hmrpc.Multicall(context.Background(), fixedCaller{v: answer}, one)
			if !errors.Is(err, hmrpc.ErrMalformed) {
				t.Fatalf("err = %v, want ErrMalformed", err)
			}
		})
	}
}

func TestMulticallPassesTransportErrorsThrough(t *testing.T) {
	_, err := hmrpc.Multicall(context.Background(), fixedCaller{err: hmrpc.ErrNoConnection}, nil)
	if !errors.Is(err, hmrpc.ErrNoConnection) {
		t.Fatalf("err = %v", err)
	}
}

func TestMulticallFlatReadsBareResults(t *testing.T) {
	desc := value.Struct{Members: []value.Member{{Name: "ADDRESS", Value: value.String("A")}}}
	fault := value.Struct{Members: []value.Member{
		{Name: "faultCode", Value: value.Int(-2)},
		{Name: "faultString", Value: value.String("Invalid device")},
	}}
	answer := value.Array{value.Bool(false), desc, value.Array{value.Int(1)}, fault}
	calls := make([]hmrpc.MulticallCall, 4)
	res, err := hmrpc.MulticallFlat(context.Background(), fixedCaller{v: answer}, calls)
	if err != nil {
		t.Fatal(err)
	}
	if res[0].Value != value.Bool(false) || !reflect.DeepEqual(res[1].Value, desc) {
		t.Fatalf("bare results = %+v", res[:2])
	}
	if !reflect.DeepEqual(res[2].Value, value.Array{value.Int(1)}) {
		t.Fatalf("an array result must stay the array, got %+v", res[2])
	}
	if f, ok := errors.AsType[*hmrpc.Fault](res[3].Err); !ok || f.Code != hmrpc.FaultUnknownDevice {
		t.Fatalf("fault entry = %+v", res[3])
	}
	// The same answer in the standard reader is malformed: a bare bool.
	if _, err := hmrpc.Multicall(context.Background(), fixedCaller{v: answer}, calls); !errors.Is(err, hmrpc.ErrMalformed) {
		t.Fatalf("standard reader on a flat answer: err = %v", err)
	}
}

func TestMulticallFlatRejectsMalformedAnswers(t *testing.T) {
	one := []hmrpc.MulticallCall{{Method: "x"}}
	for name, answer := range map[string]value.Value{
		"not an array":  value.String("x"),
		"wrong count":   value.Array{},
		"missing entry": value.Array{nil},
	} {
		if _, err := hmrpc.MulticallFlat(context.Background(), fixedCaller{v: answer}, one); !errors.Is(err, hmrpc.ErrMalformed) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	if _, err := hmrpc.MulticallFlat(context.Background(), fixedCaller{err: &hmrpc.Fault{Code: -2}}, one); err == nil {
		t.Fatal("a fault for the whole batch must be the error")
	}
}

func TestMuxMulticallDropsTheBatchWhenASubCallDrops(t *testing.T) {
	m := hmrpc.NewMux()
	m.Handle("ok", func(context.Context, []value.Value) (value.Value, error) { return value.Int(1), nil })
	m.Handle("gone", func(context.Context, []value.Value) (value.Value, error) {
		return nil, hmrpc.ErrDropConnection
	})
	call := func(name string) value.Value {
		return value.Struct{Members: []value.Member{
			{Name: "methodName", Value: value.String(name)},
			{Name: "params", Value: value.Array{}},
		}}
	}
	_, err := m.ServeRPC(context.Background(), "system.multicall",
		[]value.Value{value.Array{call("ok"), call("gone"), call("ok")}})
	if !errors.Is(err, hmrpc.ErrDropConnection) {
		t.Fatalf("multicall = %v; want hmrpc.ErrDropConnection", err)
	}
}

// A Mux served without a receipt stamps one per request: the sub-calls of a
// multicall share it, the next request gets another batch id.
func TestMuxStampsOneReceiptPerRequest(t *testing.T) {
	m := hmrpc.NewMux()
	type seen struct {
		at    time.Time
		batch uint64
	}
	var got []seen
	m.Handle("event", func(ctx context.Context, _ []value.Value) (value.Value, error) {
		at, ok1 := hmrpc.ReceivedAt(ctx)
		b, ok2 := hmrpc.Batch(ctx)
		if !ok1 || !ok2 {
			t.Fatalf("no receipt in a served call")
		}
		got = append(got, seen{at, b})
		return nil, nil
	})
	batch := value.Array{call("event"), call("event"), call("event")}
	for range 2 {
		if _, err := m.ServeRPC(context.Background(), "system.multicall", []value.Value{batch}); err != nil {
			t.Fatal(err)
		}
	}
	if len(got) != 6 || got[1] != got[0] || got[2] != got[0] || got[4] != got[3] || got[5] != got[3] || got[0].batch == got[3].batch {
		t.Fatalf("receipts %+v", got)
	}
	// A receipt the caller stamped is kept.
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	got = nil
	if _, err := m.ServeRPC(hmrpc.WithReceipt(context.Background(), at, 42), "event", nil); err != nil {
		t.Fatal(err)
	}
	if got[0] != (seen{at, 42}) {
		t.Fatalf("stamped receipt replaced: %+v", got[0])
	}
}

// Outside a receive path neither is known; a zero time or batch reads as
// absent.
func TestReceiptAbsentOutsideAReceivePath(t *testing.T) {
	ctx := context.Background()
	if _, ok := hmrpc.ReceivedAt(ctx); ok {
		t.Error("ReceivedAt ok on a bare context")
	}
	if _, ok := hmrpc.Batch(ctx); ok {
		t.Error("Batch ok on a bare context")
	}
	ctx = hmrpc.WithReceipt(ctx, time.Time{}, 0)
	if _, ok := hmrpc.ReceivedAt(ctx); ok {
		t.Error("ReceivedAt ok for a zero time")
	}
	if _, ok := hmrpc.Batch(ctx); ok {
		t.Error("Batch ok for a zero batch")
	}
}

// TestMuxMulticallStopsAtItsAnswerLimit gives a batch room for two results
// of 1000 bytes: the third is one too many, and the fourth does not run.
func TestMuxMulticallStopsAtItsAnswerLimit(t *testing.T) {
	m := hmrpc.NewMux()
	ran := 0
	m.Handle("text", func(context.Context, []value.Value) (value.Value, error) {
		ran++
		return value.String(strings.Repeat("x", 1000)), nil
	})
	batch := value.Array{call("text"), call("text"), call("text"), call("text")}
	run := func(params ...value.Value) error {
		ran = 0
		_, err := m.ServeRPC(context.Background(), "system.multicall", params)
		return err
	}

	m.SetBatchAnswerLimit(2500)
	f, ok := errors.AsType[*hmrpc.Fault](run(batch))
	if !ok || f.Code != hmrpc.FaultGeneral || !strings.Contains(f.Message, "exceeds 2500 bytes") {
		t.Errorf("%v, want fault -1 naming the limit", f)
	}
	if ran != 3 {
		t.Errorf("%d sub-calls ran, want 3", ran)
	}
	if err := run(batch[:2]); err != nil {
		t.Errorf("a batch below the limit: %v", err)
	}
	// Each inner batch fits on its own; together they do not.
	inner := call("system.multicall", batch[:2])
	if err := run(value.Array{inner, inner}); err == nil || ran != 3 {
		t.Errorf("inner batches: %v after %d sub-calls, want a fault after 3", err, ran)
	}
	m.SetBatchAnswerLimit(0)
	if err := run(batch); err != nil {
		t.Errorf("at the default limit: %v", err)
	}
}
