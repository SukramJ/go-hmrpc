// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"bytes"
	"context"
	"net"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/hmrpctest"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// observedProfile is what a process was seen to do: in the golden corpus,
// or by driving the fake. A field nil or empty where the corpus holds no
// witness is listed in unwitnessed instead of compared.
type observedProfile struct {
	pingArray     bool
	pongAddress   string
	multicall     bool
	beforeInit    []string
	afterInit     []string
	latestURLOnly bool
}

// The properties a target's corpus cannot witness: CUxD's captures hold no
// timed probe round, so neither its init order nor what a second URL does.
var unwitnessed = map[string][]string{"CUxD": {"init order", "latest URL only"}}

// initCallbacks are the calls to a new client the fake reproduces.
var initCallbacks = []string{"system.listMethods", "listDevices"}

// TestFakeProfilesMatchTheGoldenCorpus drives every fake process and
// compares what it does with what its target did in the golden corpus:
// the ping answer, the PONG's address and envelope, the callbacks before
// and after init answers, and whether a second URL under one id replaces
// the first. A fake drift or a recapture that changes a process turns it
// red, naming the property.
func TestFakeProfilesMatchTheGoldenCorpus(t *testing.T) {
	all, err := hmrpctest.Exchanges()
	if err != nil {
		t.Fatal(err)
	}
	for name := range fakeProfiles {
		if _, ok := corpusTarget[name]; !ok && !slices.Contains(unprofiledTargets, name) {
			t.Errorf("fake process %s has neither a corpus target nor an exemption", name)
		}
	}
	for name, target := range corpusTarget {
		t.Run(name, func(t *testing.T) {
			want := corpusProfile(t, all, target)
			got := fakeObserved(t, name)
			skip := unwitnessed[target]
			check := func(prop string, ok bool, g, w any) {
				t.Helper()
				if slices.Contains(skip, prop) {
					return
				}
				if !ok {
					t.Errorf("%s: fake %v, corpus %v", prop, g, w)
				}
			}
			check("ping answer is an array", got.pingArray == want.pingArray, got.pingArray, want.pingArray)
			check("PONG address", got.pongAddress == want.pongAddress, got.pongAddress, want.pongAddress)
			check("events in system.multicall", got.multicall == want.multicall, got.multicall, want.multicall)
			check("init order", slices.Equal(got.beforeInit, want.beforeInit) && slices.Equal(got.afterInit, want.afterInit),
				[2][]string{got.beforeInit, got.afterInit}, [2][]string{want.beforeInit, want.afterInit})
			check("latest URL only", got.latestURLOnly == want.latestURLOnly, got.latestURLOnly, want.latestURLOnly)
		})
	}
}

// corpusProfile reads target's profile from the golden exchanges. A
// missing exchange fails the test: no property takes a default.
func corpusProfile(t *testing.T, all []hmrpctest.Exchange, target string) observedProfile {
	t.Helper()
	var p observedProfile
	bin := target == "CUxD"

	// The ping answer: XML-RPC ping_xmlrpc, or CUxD's ping_binrpc.
	pingName, pingProto := "ping_xmlrpc", "xmlrpc"
	if bin {
		pingName, pingProto = "ping_binrpc", "binrpc"
	}
	ping := exchange(t, all, target, pingProto, pingName)
	_, p.pingArray = answerOf(t, *ping, bin).(value.Array)

	// The PONG: every callback of target carrying one, bare or batched.
	cbProto := "callback-xmlrpc"
	if bin {
		cbProto = "callback-binrpc"
	}
	seen := 0
	for i := range all {
		e := &all[i]
		if e.Target != target || e.Protocol != cbProto {
			continue
		}
		method, events := callbackEvents(t, *e, bin)
		for _, ev := range events {
			if len(ev) != 4 || ev[2] != value.String("PONG") {
				continue
			}
			addr, _ := value.AsString(ev[1])
			mc := method == "system.multicall"
			if seen > 0 && (addr != p.pongAddress || mc != p.multicall) {
				t.Fatalf("%s: PONGs disagree: %s multicall=%v and %s multicall=%v", target, p.pongAddress, p.multicall, addr, mc)
			}
			p.pongAddress, p.multicall = addr, mc
			seen++
		}
	}
	if seen == 0 {
		t.Fatalf("%s: no PONG in the corpus", target)
	}
	if bin {
		return p
	}

	// The init order: the "half" probe round's callbacks against its
	// init answer, as callback.TestGoldenProbeInitAnswerOrder reads them.
	initAns := exchange(t, all, target, "xmlrpc", "half_init")
	if initAns.AtMillis == nil {
		t.Fatalf("%s: half_init has no time", target)
	}
	for _, m := range initCallbacks {
		cb := findExchange(all, target, "callback-xmlrpc", "half_"+m)
		switch {
		case cb == nil:
		case cb.AtMillis == nil:
			t.Fatalf("%s: half_%s has no time", target, m)
		case *cb.AtMillis < *initAns.AtMillis:
			p.beforeInit = append(p.beforeInit, m)
		default:
			p.afterInit = append(p.afterInit, m)
		}
	}

	// A second URL under one id: the ping after both inits reaches
	// receiver a only when the process kept the first URL
	// (callback.TestGoldenProbeSameIDOnTwoURLs). That it reached receiver
	// b is required, so a round missing its PONGs cannot read as "a
	// dropped".
	exchange(t, all, target, "xmlrpc", "twourls_init_b")
	twoPing := exchange(t, all, target, "xmlrpc", "twourls_ping")
	deinitA := exchange(t, all, target, "xmlrpc", "twourls_deinit_a")
	if twoPing.AtMillis == nil || deinitA.AtMillis == nil {
		t.Fatalf("%s: twourls_ping or twourls_deinit_a has no time", target)
	}
	id := "hmrpc-capture-twourls-" + target
	reached := map[string]bool{}
	for i := range all {
		e := &all[i]
		if e.Target != target || e.Protocol != "callback-xmlrpc" || !strings.HasPrefix(e.Name, "twourls_") {
			continue
		}
		rx := strings.SplitN(strings.TrimPrefix(e.Name, "twourls_"), "_", 2)[0]
		if rx != "a" && rx != "b" {
			continue
		}
		if e.AtMillis == nil {
			t.Fatalf("%s: %s has no time", target, e.Name)
		}
		if *e.AtMillis < *twoPing.AtMillis || *e.AtMillis > *deinitA.AtMillis {
			continue
		}
		_, events := callbackEvents(t, *e, false)
		for _, ev := range events {
			if len(ev) == 4 && ev[2] == value.String("PONG") && ev[3] == value.String(id) {
				reached[rx] = true
			}
		}
	}
	if !reached["b"] {
		t.Fatalf("%s: the PONG of twourls_ping reached no second URL", target)
	}
	p.latestURLOnly = !reached["a"]
	return p
}

func findExchange(all []hmrpctest.Exchange, target, protocol, name string) *hmrpctest.Exchange {
	for i := range all {
		if all[i].Target == target && all[i].Protocol == protocol && all[i].Name == name {
			return &all[i]
		}
	}
	return nil
}

func exchange(t *testing.T, all []hmrpctest.Exchange, target, protocol, name string) *hmrpctest.Exchange {
	t.Helper()
	e := findExchange(all, target, protocol, name)
	if e == nil {
		t.Fatalf("%s: no %s exchange %s in the corpus", target, protocol, name)
	}
	return e
}

func answerOf(t *testing.T, e hmrpctest.Exchange, bin bool) value.Value {
	t.Helper()
	raw, err := e.Response()
	if err != nil {
		t.Fatal(err)
	}
	if bin {
		r, err := binrpc.ReadResponse(bytes.NewReader(raw))
		if err != nil || r.Fault != nil {
			t.Fatalf("%s/%s: %+v %v", e.Target, e.Name, r, err)
		}
		return r.Value
	}
	r, err := xmlrpc.DecodeResponse(bytes.NewReader(raw))
	if err != nil || r.Fault != nil || len(r.Params) != 1 {
		t.Fatalf("%s/%s: %+v %v", e.Target, e.Name, r, err)
	}
	return r.Params[0]
}

// callbackEvents decodes a callback request into its method and the parameters
// of every event it carries, bare or inside a system.multicall.
func callbackEvents(t *testing.T, e hmrpctest.Exchange, bin bool) (string, [][]value.Value) {
	t.Helper()
	raw, err := e.Request()
	if err != nil {
		t.Fatal(err)
	}
	var method string
	var params []value.Value
	if bin {
		r, err := binrpc.ReadRequest(bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("%s/%s: %v", e.Target, e.Name, err)
		}
		method, params = r.Method, r.Params
	} else {
		mc, err := xmlrpc.DecodeCall(bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("%s/%s: %v", e.Target, e.Name, err)
		}
		method, params = mc.Method, mc.Params
	}
	return method, unroll(method, params)
}

// unroll returns the parameters of every event in one request.
func unroll(method string, params []value.Value) [][]value.Value {
	switch method {
	case "event":
		return [][]value.Value{params}
	case "system.multicall":
		if len(params) != 1 {
			return nil
		}
		arr, _ := value.AsArray(params[0])
		var out [][]value.Value
		for _, c := range arr {
			if m, _ := value.Field[value.String](c, "methodName"); m == "event" {
				p, _ := value.Field[value.Array](c, "params")
				out = append(out, p)
			}
		}
		return out
	}
	return nil
}

// callRecorder is a callback server that records every request as it
// arrives, the envelope included.
type callRecorder struct {
	// answers reads the fake's count of answered inits as each call
	// arrives; nil reads zero.
	answers func() int64

	mu    sync.Mutex
	calls []recordedCall
}

type recordedCall struct {
	at      time.Time
	answers int64
	method  string
	params  []value.Value
}

func (r *callRecorder) ServeRPC(_ context.Context, method string, params []value.Value) (value.Value, error) {
	var n int64
	if r.answers != nil {
		n = r.answers()
	}
	r.mu.Lock()
	r.calls = append(r.calls, recordedCall{time.Now(), n, method, params})
	r.mu.Unlock()
	switch method {
	case "system.multicall":
		n := 0
		if len(params) == 1 {
			arr, _ := value.AsArray(params[0])
			n = len(arr)
		}
		out := make(value.Array, n)
		for i := range out {
			out[i] = value.Array{value.Bool(true)}
		}
		return out, nil
	case "listDevices", "system.listMethods":
		return value.Array{}, nil
	}
	return value.Bool(true), nil
}

func (r *callRecorder) since(t0 time.Time) []recordedCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []recordedCall
	for _, c := range r.calls {
		if !c.at.Before(t0) {
			out = append(out, c)
		}
	}
	return out
}

// pong returns the first PONG for id recorded since t0.
func (r *callRecorder) pong(t0 time.Time, id string) (recordedCall, []value.Value, bool) {
	for _, c := range r.since(t0) {
		for _, ev := range unroll(c.method, c.params) {
			if len(ev) == 4 && ev[2] == value.String("PONG") && ev[3] == value.String(id) {
				return c, ev, true
			}
		}
	}
	return recordedCall{}, nil, false
}

// startRecorder serves r over XML-RPC, or over BIN-RPC, and returns the
// callback URL to announce.
func startRecorder(t *testing.T, r *callRecorder, bin bool) string {
	t.Helper()
	if !bin {
		srv := httptest.NewServer(xmlrpc.NewServer(r))
		t.Cleanup(srv.Close)
		return srv.URL + "/"
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = binrpc.NewServer(r).Serve(ln) }()
	t.Cleanup(func() { _ = ln.Close() })
	return "xmlrpc_bin://" + ln.Addr().String()
}

// fakeObserved drives the fake process name: init from a recording
// client, a ping, then a second URL under the same id and another ping.
func fakeObserved(t *testing.T, name string) observedProfile {
	t.Helper()
	bin := name == "CUxD"
	var p *fakeProc
	if bin {
		p = newFakeCCU(t).addBINProc(t, name)
	} else {
		p = newFakeCCU(t, name).proc(name)
	}
	c, err := callbackClient(p.url())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	const id = "fake-profile"
	recA, recB := &callRecorder{answers: p.initAnswers.Load}, &callRecorder{}
	urlA, urlB := startRecorder(t, recA, bin), startRecorder(t, recB, bin)

	var o observedProfile
	t0 := time.Now()
	if _, err := c.Call(ctx, "init", value.String(urlA), value.String(id)); err != nil {
		t.Fatal(err)
	}
	// Ordered by the fake's own count of answered inits, not by clocks: a
	// callback started after the answer can reach the recorder before the
	// client has read the answer, and a coarse wall clock (Windows) gives
	// both one time.
	time.Sleep(300 * time.Millisecond)
	for _, cl := range recA.since(t0) {
		if !slices.Contains(initCallbacks, cl.method) {
			continue
		}
		if cl.answers == 0 {
			o.beforeInit = append(o.beforeInit, cl.method)
		} else {
			o.afterInit = append(o.afterInit, cl.method)
		}
	}

	t1 := time.Now()
	ans, err := c.Call(ctx, "ping", value.String(id))
	if err != nil {
		t.Fatal(err)
	}
	_, o.pingArray = ans.(value.Array)
	var pc recordedCall
	var ev []value.Value
	eventually(t, name+" PONG", func() bool {
		var ok bool
		pc, ev, ok = recA.pong(t1, id)
		return ok
	})
	o.pongAddress, _ = value.AsString(ev[1])
	o.multicall = pc.method == "system.multicall"

	if _, err := c.Call(ctx, "init", value.String(urlB), value.String(id)); err != nil {
		t.Fatal(err)
	}
	t2 := time.Now()
	if _, err := c.Call(ctx, "ping", value.String(id)); err != nil {
		t.Fatal(err)
	}
	eventually(t, name+" PONG at the second URL", func() bool { _, _, ok := recB.pong(t2, id); return ok })
	time.Sleep(200 * time.Millisecond)
	_, _, reachedA := recA.pong(t2, id)
	o.latestURLOnly = !reachedA
	if closer, ok := c.(interface{ Close() error }); ok {
		_ = closer.Close()
	}
	return o
}
