// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package callback_test

import (
	"context"
	"errors"
	"net"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

type call struct {
	name string
	args []any
}

type recorder struct {
	callback.Unimplemented
	calls []call
	fail  error
	list  []value.Value
}

func (r *recorder) add(name string, args ...any) error {
	r.calls = append(r.calls, call{name, args})
	return r.fail
}

func (r *recorder) Event(_ context.Context, i, a, p string, v value.Value) error {
	return r.add("event", i, a, p, v)
}

func (r *recorder) NewDevices(_ context.Context, i string, d []value.Value) error {
	return r.add("newDevices", i, d)
}

func (r *recorder) DeleteDevices(_ context.Context, i string, a []string) error {
	return r.add("deleteDevices", i, a)
}

func (r *recorder) UpdateDevice(_ context.Context, i, a string, h int) error {
	return r.add("updateDevice", i, a, h)
}

func (r *recorder) ReplaceDevice(_ context.Context, i, o, n string) error {
	return r.add("replaceDevice", i, o, n)
}

func (r *recorder) ReaddedDevice(_ context.Context, i string, a []string) error {
	return r.add("readdedDevice", i, a)
}

func (r *recorder) FirmwareUpdateStatusChanged(_ context.Context, i, a string, s int) error {
	return r.add("firmwareUpdateStatusChanged", i, a, s)
}

func (r *recorder) ListDevices(_ context.Context, i string) ([]value.Value, error) {
	return r.list, r.add("listDevices", i)
}

func (r *recorder) Error(_ context.Context, i string, c int, m string) { _ = r.add("error", i, c, m) }

func s(v string) value.Value { return value.String(v) }

func TestEveryCallbackReachesTheHandler(t *testing.T) {
	desc := value.Struct{Members: []value.Member{{Name: "ADDRESS", Value: s("A")}}}
	cases := []struct {
		method string
		params []value.Value
		want   call
		result value.Value
	}{
		{"event", []value.Value{s("if"), s("A:1"), s("STATE"), value.Bool(true)}, call{"event", []any{"if", "A:1", "STATE", value.Bool(true)}}, value.Nil{}},
		{"newDevices", []value.Value{s("if"), value.Array{desc}}, call{"newDevices", []any{"if", []value.Value{desc}}}, value.Nil{}},
		{"deleteDevices", []value.Value{s("if"), value.Array{s("A")}}, call{"deleteDevices", []any{"if", []string{"A"}}}, value.Nil{}},
		{"readdedDevice", []value.Value{s("if"), value.Array{s("A")}}, call{"readdedDevice", []any{"if", []string{"A"}}}, value.Nil{}},
		{"updateDevice", []value.Value{s("if"), s("A"), value.Int(1)}, call{"updateDevice", []any{"if", "A", 1}}, value.Nil{}},
		{"replaceDevice", []value.Value{s("if"), s("A"), s("B")}, call{"replaceDevice", []any{"if", "A", "B"}}, value.Nil{}},
		{"firmwareUpdateStatusChanged", []value.Value{s("if"), s("A"), value.Int(3)}, call{"firmwareUpdateStatusChanged", []any{"if", "A", 3}}, value.Nil{}},
		{"error", []value.Value{s("if"), value.Int(-5), s("boom")}, call{"error", []any{"if", -5, "boom"}}, value.Nil{}},
		{"error", []value.Value{s("if"), s(" -7 "), s("boom")}, call{"error", []any{"if", -7, "boom"}}, value.Nil{}},
		{"error", []value.Value{s("if"), value.Bool(true), s("boom")}, call{"error", []any{"if", 0, "boom"}}, value.Nil{}},
		{"listDevices", []value.Value{s("if")}, call{"listDevices", []any{"if"}}, value.Array{}},
	}
	for _, tc := range cases {
		t.Run(tc.method, func(t *testing.T) {
			r := &recorder{}
			got, err := callback.NewMux(r).ServeRPC(context.Background(), tc.method, tc.params)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tc.result) {
				t.Fatalf("result = %#v, want %#v", got, tc.result)
			}
			if len(r.calls) != 1 || !reflect.DeepEqual(r.calls[0], tc.want) {
				t.Fatalf("calls = %#v, want %#v", r.calls, tc.want)
			}
		})
	}
}

func TestSetReadyConfigIsAcknowledgedWithTrue(t *testing.T) {
	r := &recorder{}
	got, err := callback.NewMux(r).ServeRPC(context.Background(), "setReadyConfig", []value.Value{s("if"), s("A")})
	if err != nil || got != value.Bool(true) {
		t.Fatalf("setReadyConfig = %v, %v", got, err)
	}
	if len(r.calls) != 0 {
		t.Fatalf("handler called: %v", r.calls)
	}
}

func TestReplaceDeviceIsListed(t *testing.T) {
	got, err := callback.NewMux(&recorder{}).ServeRPC(context.Background(), "system.listMethods", nil)
	if err != nil {
		t.Fatal(err)
	}
	names, _ := value.AsStrings(got)
	for _, want := range []string{"replaceDevice", "event", "newDevices", "listDevices", "setReadyConfig", "firmwareUpdateStatusChanged", "system.multicall"} {
		if !slices.Contains(names, want) {
			t.Errorf("system.listMethods lacks %s: %v", want, names)
		}
	}
}

// lister is a recorder that hears who asks for the methods.
type lister struct {
	recorder
	asked []string
}

func (l *lister) MethodsListed(_ context.Context, interfaceID string) {
	l.asked = append(l.asked, interfaceID)
}

// A MethodLister hears every question with the interface it came from, and the
// answer is the one a handler without it gives.
func TestMethodListerHearsTheQuestion(t *testing.T) {
	l := &lister{}
	m := callback.NewMux(l)
	plain, err := callback.NewMux(&recorder{}).ServeRPC(t.Context(), "system.listMethods", []value.Value{s("if")})
	if err != nil {
		t.Fatal(err)
	}
	for _, params := range [][]value.Value{{s("if")}, nil, {value.Int(1)}} {
		got, err := m.ServeRPC(t.Context(), "system.listMethods", params)
		if err != nil || !reflect.DeepEqual(got, plain) {
			t.Errorf("%v: %v, %v, want %v", params, got, err, plain)
		}
	}
	if want := []string{"if", "", ""}; !slices.Equal(l.asked, want) {
		t.Errorf("asked by %q, want %q", l.asked, want)
	}
}

func TestListDevicesAnswersTheHandlersList(t *testing.T) {
	dev := value.Struct{Members: []value.Member{{Name: "ADDRESS", Value: s("A")}, {Name: "VERSION", Value: value.Int(5)}}}
	got, err := callback.NewMux(&recorder{list: []value.Value{dev}}).ServeRPC(context.Background(), "listDevices", []value.Value{s("if")})
	if err != nil || !reflect.DeepEqual(got, value.Array{dev}) {
		t.Fatalf("listDevices = %v, %v", got, err)
	}
}

func TestHandlerErrorsBecomeFaultsExceptForError(t *testing.T) {
	r := &recorder{fail: errors.New("refused")}
	m := callback.NewMux(r)
	if _, err := m.ServeRPC(context.Background(), "event", []value.Value{s("if"), s("A:1"), s("STATE"), value.Int(1)}); err == nil {
		t.Fatal("event: handler error swallowed")
	}
	if _, err := m.ServeRPC(context.Background(), "listDevices", []value.Value{s("if")}); err == nil {
		t.Fatal("listDevices: handler error swallowed")
	}
	if _, err := m.ServeRPC(context.Background(), "error", []value.Value{s("if"), value.Int(1), s("x")}); err != nil {
		t.Fatalf("error must never fail: %v", err)
	}
}

func TestMalformedCallbacksAreFaults(t *testing.T) {
	cases := map[string][]value.Value{
		"event":                       {s("if"), s("A"), s("P")},
		"newDevices":                  {s("if"), s("not an array")},
		"deleteDevices":               {s("if"), value.Array{value.Int(1)}},
		"updateDevice":                {s("if"), s("A"), s("x")},
		"replaceDevice":               {s("if")},
		"readdedDevice":               {s("if")},
		"firmwareUpdateStatusChanged": {s("if"), s("A"), s("x")},
		"setReadyConfig":              {s("if")},
		"error":                       {s("if")},
		"listDevices":                 {},
	}
	for method, params := range cases {
		t.Run(method, func(t *testing.T) {
			r := &recorder{}
			if _, err := callback.NewMux(r).ServeRPC(context.Background(), method, params); err == nil {
				t.Fatal("no fault")
			}
			if len(r.calls) != 0 {
				t.Fatalf("handler called: %v", r.calls)
			}
		})
	}
	r := &recorder{}
	if _, err := callback.NewMux(r).ServeRPC(context.Background(), "event", []value.Value{value.Int(1), s("A"), s("P"), value.Int(1)}); err == nil {
		t.Fatal("event with a non-string interface id must be a fault")
	}
	if _, err := callback.NewMux(r).ServeRPC(context.Background(), "newDevices", []value.Value{value.Int(1), value.Array{}}); err == nil {
		t.Fatal("newDevices with a non-string interface id must be a fault")
	}
}

// TestLenientArgumentsAreDeliveredEmpty pins the other side: the methods
// that read their string arguments leniently deliver a call whose interface
// id has the wrong kind, with the id empty, instead of answering a fault.
func TestLenientArgumentsAreDeliveredEmpty(t *testing.T) {
	cases := map[string][]value.Value{
		"deleteDevices":               {value.Int(1), value.Array{s("A")}},
		"readdedDevice":               {value.Int(1), value.Array{s("A")}},
		"updateDevice":                {value.Int(1), s("A"), value.Int(0)},
		"replaceDevice":               {value.Int(1), s("A"), s("B")},
		"firmwareUpdateStatusChanged": {value.Int(1), s("A"), value.Int(0)},
		"error":                       {value.Int(1), value.Int(1), s("boom")},
		"listDevices":                 {value.Int(1)},
	}
	for method, params := range cases {
		t.Run(method, func(t *testing.T) {
			r := &recorder{}
			if _, err := callback.NewMux(r).ServeRPC(context.Background(), method, params); err != nil {
				t.Fatalf("fault: %v", err)
			}
			if len(r.calls) != 1 || r.calls[0].name != method {
				t.Fatalf("handler calls = %v, want one %s", r.calls, method)
			}
			if id := r.calls[0].args[0]; id != "" {
				t.Fatalf("interface id = %v, want empty", id)
			}
		})
	}
}

func TestArityFaultIsAGeneralFault(t *testing.T) {
	_, err := callback.NewMux(&recorder{}).ServeRPC(context.Background(), "event", nil)
	if f, ok := errors.AsType[*hmrpc.Fault](err); !ok || f.Code != hmrpc.FaultGeneral {
		t.Fatalf("err = %v", err)
	}
}

func TestUnimplementedAcceptsEverything(t *testing.T) {
	m := callback.NewMux(callback.Unimplemented{})
	ctx := context.Background()
	calls := map[string][]value.Value{
		"event":                       {s("if"), s("A:1"), s("P"), value.Int(1)},
		"newDevices":                  {s("if"), value.Array{}},
		"deleteDevices":               {s("if"), value.Array{}},
		"readdedDevice":               {s("if"), value.Array{}},
		"updateDevice":                {s("if"), s("A"), value.Int(0)},
		"replaceDevice":               {s("if"), s("A"), s("B")},
		"firmwareUpdateStatusChanged": {s("if"), s("A"), value.Int(0)},
		"error":                       {s("if"), value.Int(0), s("")},
	}
	for method, p := range calls {
		if _, err := m.ServeRPC(ctx, method, p); err != nil {
			t.Errorf("%s: %v", method, err)
		}
	}
	got, err := m.ServeRPC(ctx, "listDevices", []value.Value{s("if")})
	if err != nil || !reflect.DeepEqual(got, value.Array{}) {
		t.Fatalf("listDevices = %#v, %v (an empty array, never nil)", got, err)
	}
}

// A CCU batches events in system.multicall; the void results must come back
// as true over the wire.
func TestMulticallOverXMLRPC(t *testing.T) {
	r := &recorder{}
	srv := httptest.NewServer(xmlrpc.NewServer(callback.NewMux(r)))
	defer srv.Close()
	c, err := xmlrpc.NewClient(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	res, err := hmrpc.Multicall(context.Background(), c, []hmrpc.MulticallCall{
		{Method: "event", Params: []value.Value{s("if"), s("A:1"), s("STATE"), value.Bool(true)}},
		{Method: "event", Params: []value.Value{s("if"), s("A:2"), s("LEVEL"), value.Double(0.5)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, x := range res {
		if x.Err != nil || x.Value != value.Bool(true) {
			t.Fatalf("result %d = %+v", i, x)
		}
	}
	if len(r.calls) != 2 || r.calls[1].args[3] != value.Double(0.5) {
		t.Fatalf("calls = %#v", r.calls)
	}
}

func TestCallbacksOverBINRPC(t *testing.T) {
	r := &recorder{}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := binrpc.NewServer(callback.NewMux(r))
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Shutdown(context.Background()) }()
	c, err := binrpc.NewClient(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Call(context.Background(), "event", s("CUxD"), s("CUX:1"), s("STATE"), value.Bool(true)); err != nil {
		t.Fatal(err)
	}
	got, err := c.Call(context.Background(), "listDevices", s("CUxD"))
	if err != nil || !reflect.DeepEqual(got, value.Array{}) {
		t.Fatalf("listDevices = %#v, %v", got, err)
	}
	if len(r.calls) != 2 || r.calls[0].name != "event" {
		t.Fatalf("calls = %#v", r.calls)
	}
}
