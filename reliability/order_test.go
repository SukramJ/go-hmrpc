// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package reliability

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// wire records what reaches the transport and answers it: a call whose
// text is a key of fail gets that error once, a call whose text is a key
// of hold is answered when the channel closes.
type wire struct {
	mu   sync.Mutex
	sent []string
	fail map[string]error
	hold map[string]chan struct{}
}

func (w *wire) Call(ctx context.Context, method string, params ...value.Value) (value.Value, error) {
	text := callText(method, params...)
	w.mu.Lock()
	w.sent = append(w.sent, text)
	err := w.fail[text]
	delete(w.fail, text)
	hold := w.hold[text]
	w.mu.Unlock()
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return value.Bool(true), err
}

func (w *wire) log() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.sent)
}

func callText(method string, params ...value.Value) string {
	parts := make([]string, 0, 1+len(params))
	parts = append(parts, method)
	for _, p := range params {
		parts = append(parts, fmt.Sprint(p))
	}
	return strings.Join(parts, " ")
}

func set(members ...value.Member) value.Struct { return value.Struct{Members: members} }

func setValue(addr, param string, v value.Value) []value.Value {
	return []value.Value{value.String(addr), value.String(param), v}
}

// goCall runs one call on its own goroutine.
func goCall(c *Caller, o CallOptions, method string, params ...value.Value) <-chan error {
	ch := make(chan error, 1)
	go func() {
		_, err := c.Call(WithCallOptions(context.Background(), o), method, params...)
		ch <- err
	}()
	return ch
}

// result waits for the outcome of a call.
func result(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("call did not return")
		return nil
	}
}

var errBusy = &hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: "device did not answer"}

// backoffPolicy leaves a test time to act during a backoff.
func backoffPolicy() Policy {
	p := fastPolicy()
	p.Retry.Initial = 150 * time.Millisecond
	p.Retry.Max = 150 * time.Millisecond
	p.Retry.Jitter = -1
	return p
}

// inBackoff starts a call that fails once and waits until it backs off.
func inBackoff(t *testing.T, c *Caller, w *wire, o CallOptions, method string, params ...value.Value) <-chan error {
	t.Helper()
	w.mu.Lock()
	if w.fail == nil {
		w.fail = map[string]error{}
	}
	w.fail[callText(method, params...)] = errBusy
	w.mu.Unlock()
	before := c.Stats().Retry.Retries
	ch := goCall(c, o, method, params...)
	waitFor(t, func() bool { return c.Stats().Retry.Retries == before+1 })
	return ch
}

// TestCallerDoesNotRepeatAWriteAfterANewerOneToTheSameTarget: the older
// write waits for its retry while the newer one is sent; the newer one
// must stay the last word.
func TestCallerDoesNotRepeatAWriteAfterANewerOneToTheSameTarget(t *testing.T) {
	t.Parallel()
	str := func(s string) value.String { return value.String(s) }
	call := func(method string, params ...value.Value) hmrpc.MulticallCall {
		return hmrpc.MulticallCall{Method: method, Params: params}
	}
	batch := func(calls ...hmrpc.MulticallCall) []value.Value {
		a := make(value.Array, 0, len(calls))
		for _, c := range calls {
			a = append(a, set(
				value.Member{Name: "methodName", Value: str(c.Method)},
				value.Member{Name: "params", Value: value.Array(c.Params)},
			))
		}
		return []value.Value{a}
	}
	on, off := value.Bool(true), value.Bool(false)
	state := func(v value.Value) value.Member { return value.Member{Name: "STATE", Value: v} }
	level := func(v float64) value.Member { return value.Member{Name: "LEVEL", Value: value.Double(v)} }
	tests := []struct {
		name         string
		older, newer hmrpc.MulticallCall
		opts         CallOptions
		superseded   bool
	}{
		{"setValue, same parameter", call("setValue", setValue("A:1", "STATE", on)...), call("setValue", setValue("A:1", "STATE", off)...), CallOptions{}, true},
		{"setValue, same parameter, tagged and superseding", call("setValue", setValue("A:1", "STATE", on)...), call("setValue", setValue("A:1", "STATE", off)...), CallOptions{Address: "A:1", Supersede: true}, true},
		{"setValue, other parameter", call("setValue", setValue("A:1", "STATE", on)...), call("setValue", setValue("A:1", "LEVEL", off)...), CallOptions{Address: "A:1"}, false},
		{"setValue, other channel", call("setValue", setValue("A:1", "STATE", on)...), call("setValue", setValue("A:2", "STATE", off)...), CallOptions{}, false},
		{"putParamset VALUES after setValue", call("setValue", setValue("A:1", "STATE", on)...), call("putParamset", str("A:1"), str("VALUES"), set(state(off))), CallOptions{}, true},
		{"setValue after putParamset VALUES", call("putParamset", str("A:1"), str("VALUES"), set(level(1), state(on))), call("setValue", setValue("A:1", "STATE", off)...), CallOptions{}, true},
		{"putParamset, disjoint members", call("putParamset", str("A:1"), str("MASTER"), set(level(1))), call("putParamset", str("A:1"), str("MASTER"), set(state(on))), CallOptions{}, false},
		{"putParamset, other paramset", call("putParamset", str("A:1"), str("MASTER"), set(state(on))), call("putParamset", str("A:1"), str("VALUES"), set(state(on))), CallOptions{}, false},
		{"system.multicall holding the write", call("system.multicall", batch(call("setValue", setValue("A:1", "STATE", on)...))...), call("setValue", setValue("A:1", "STATE", off)...), CallOptions{}, true},
		{"install mode", call("setInstallMode", on, value.Int(60)), call("setInstallMode", off), CallOptions{}, true},
		{"install mode with a whitelist", call("setInstallModeWithWhitelist", on, value.Int(60)), call("setInstallMode", off), CallOptions{}, true},
		{"link added and removed", call("addLink", str("A:1"), str("B:1")), call("removeLink", str("A:1"), str("B:1")), CallOptions{}, true},
		{"other link", call("addLink", str("A:1"), str("B:1")), call("removeLink", str("A:1"), str("B:2")), CallOptions{}, false},
		{"a method without a known target", call("updateFirmware", str("A")), call("updateFirmware", str("A")), CallOptions{}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w := &wire{}
			c := Wrap(w, WithPolicy(backoffPolicy()))
			defer c.Close()
			older := inBackoff(t, c, w, CallOptions{Address: tc.opts.Address}, tc.older.Method, tc.older.Params...)
			if err := result(t, goCall(c, tc.opts, tc.newer.Method, tc.newer.Params...)); err != nil {
				t.Fatalf("newer call: %v", err)
			}
			err := result(t, older)
			a, b := callText(tc.older.Method, tc.older.Params...), callText(tc.newer.Method, tc.newer.Params...)
			want := []string{a, b, a}
			if tc.superseded {
				want = want[:2]
				if !errors.Is(err, ErrSuperseded) || !strings.Contains(err.Error(), errBusy.Message) {
					t.Errorf("older call: %v, want ErrSuperseded naming the last failure", err)
				}
			} else if err != nil {
				t.Errorf("older call: %v", err)
			}
			if got := w.log(); !slices.Equal(got, want) {
				t.Errorf("sent %q, want %q", got, want)
			}
			if n := len(c.order.live); n != 0 {
				t.Errorf("%d finished calls are still tracked", n)
			}
		})
	}
}

// TestCallerRetryLeavesNewerCallsQueued: a superseding call that comes
// back from its backoff cancels older calls only.
func TestCallerRetryLeavesNewerCallsQueued(t *testing.T) {
	t.Parallel()
	w := &wire{hold: map[string]chan struct{}{callText("setValue", setValue("B:1", "STATE", value.Bool(true))...): make(chan struct{})}}
	c := Wrap(w, WithPolicy(backoffPolicy()))
	defer c.Close()
	o := CallOptions{Address: "A:1", Supersede: true}
	older := inBackoff(t, c, w, o, "setValue", setValue("A:1", "STATE", value.Bool(true))...)
	holder := goCall(c, CallOptions{}, "setValue", setValue("B:1", "STATE", value.Bool(true))...)
	waitFor(t, func() bool { return c.Stats().Write.InFlight == 1 })
	// Another parameter, so only the address ties the two calls together.
	newer := goCall(c, CallOptions{Address: "A:1"}, "setValue", setValue("A:1", "LEVEL", value.Int(1))...)
	waitFor(t, func() bool { return c.Stats().Write.Waiting == 1 })
	waitFor(t, func() bool { return c.Stats().Write.Waiting == 2 }) // the retry has queued
	close(w.hold[callText("setValue", setValue("B:1", "STATE", value.Bool(true))...)])
	for name, ch := range map[string]<-chan error{"older": older, "holder": holder, "newer": newer} {
		if err := result(t, ch); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestCallerSupersedeEndsABackoffAtOnce: the superseded call does not sit
// out its fixed delay, and one on the wire is not repeated.
func TestCallerSupersedeEndsABackoffAtOnce(t *testing.T) {
	t.Parallel()
	p := backoffPolicy()
	p.Retry.Initial, p.Retry.Max = time.Hour, time.Hour
	w := &wire{}
	c := Wrap(w, WithPolicy(p))
	defer c.Close()
	older := inBackoff(t, c, w, CallOptions{Address: "A:1"}, "setValue", setValue("A:1", "STATE", value.Bool(true))...)
	if err := result(t, goCall(c, CallOptions{Address: "A:1", Supersede: true}, "setValue", setValue("A:1", "LEVEL", value.Int(1))...)); err != nil {
		t.Fatal(err)
	}
	if err := result(t, older); !errors.Is(err, ErrSuperseded) {
		t.Fatalf("older call: %v, want ErrSuperseded", err)
	}

	purged := inBackoff(t, c, w, CallOptions{Address: "C:1"}, "setValue", setValue("C:1", "STATE", value.Bool(true))...)
	if n := c.Purge("C:1"); n != 1 {
		t.Fatalf("Purge = %d, want the call in backoff", n)
	}
	if err := result(t, purged); !errors.Is(err, ErrSuperseded) {
		t.Fatalf("purged call: %v, want ErrSuperseded", err)
	}

	onWire := callText("setValue", setValue("D:1", "STATE", value.Bool(true))...)
	release := make(chan struct{})
	w.mu.Lock()
	w.hold = map[string]chan struct{}{onWire: release}
	w.fail[onWire] = errBusy
	w.mu.Unlock()
	sending := goCall(c, CallOptions{Address: "D:1"}, "setValue", setValue("D:1", "STATE", value.Bool(true))...)
	waitFor(t, func() bool { return c.Stats().Write.InFlight == 1 })
	if n := c.Purge("D:1"); n != 0 {
		t.Fatalf("Purge = %d, want 0 for a call on the wire", n)
	}
	close(release)
	if err := result(t, sending); !errors.Is(err, ErrSuperseded) {
		t.Fatalf("call purged on the wire: %v, want ErrSuperseded", err)
	}
}

// TestCallerDropsAQueuedWriteANewerOneOvertook: priority lets the newer
// write pass the older one in the queue; the older one is then stale.
func TestCallerDropsAQueuedWriteANewerOneOvertook(t *testing.T) {
	t.Parallel()
	hold := callText("setValue", setValue("B:1", "STATE", value.Bool(true))...)
	w := &wire{hold: map[string]chan struct{}{hold: make(chan struct{})}}
	c := Wrap(w, WithPolicy(fastPolicy()))
	defer c.Close()
	holder := goCall(c, CallOptions{}, "setValue", setValue("B:1", "STATE", value.Bool(true))...)
	waitFor(t, func() bool { return c.Stats().Write.InFlight == 1 })
	older := goCall(c, CallOptions{}, "setValue", setValue("A:1", "STATE", value.Bool(true))...)
	waitFor(t, func() bool { return c.Stats().Write.Waiting == 1 })
	newer := goCall(c, CallOptions{Priority: PriorityCritical}, "setValue", setValue("A:1", "STATE", value.Bool(false))...)
	waitFor(t, func() bool { return c.Stats().Write.Waiting == 2 })
	close(w.hold[hold])
	if err := errors.Join(result(t, holder), result(t, newer)); err != nil {
		t.Fatal(err)
	}
	if err := result(t, older); !errors.Is(err, ErrSuperseded) {
		t.Fatalf("older call: %v, want ErrSuperseded", err)
	}
	if got := w.log(); len(got) != 2 {
		t.Fatalf("sent %q, want the holder and the newer write", got)
	}
}

// TestTargetMethodsMatchTheCatalogue: each listed method is a catalogued
// write whose leading parameters are the strings that name its target.
func TestTargetMethodsMatchTheCatalogue(t *testing.T) {
	t.Parallel()
	ids := map[string][]string{
		"setBidcosInterface":     {"device_address"},
		"setTeam":                {"channel_address"},
		"addLink":                {"sender_address", "receiver_address"},
		"removeLink":             {"sender_address", "receiver_address"},
		"setLinkInfo":            {"sender_address", "receiver_address"},
		"setMetadata":            {"object_id", "data_id"},
		"setVolatileMetadata":    {"data_id"},
		"deleteVolatileMetadata": {"data_id"},
		"reportValueUsage":       {"address", "value_id"},
	}
	for method, m := range targetMethods {
		info, ok := hmrpc.LookupMethod(method)
		if !ok || info.Effect == hmrpc.EffectRead {
			t.Errorf("%s: not a catalogued write", method)
			continue
		}
		if m.ids != len(ids[method]) {
			t.Errorf("%s: %d leading parameters, want %q", method, m.ids, ids[method])
			continue
		}
		for i, name := range ids[method] {
			if i >= len(info.Params) || info.Params[i].Name != name || info.Params[i].Type != "string" {
				t.Errorf("%s: parameter %d is not the string %s in the catalogue", method, i, name)
			}
		}
	}
}
