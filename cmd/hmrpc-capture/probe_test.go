// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// fakeProcess is an interface process reduced to the callback table: init
// asks the receiver for its devices and announces the missing ones, ping
// sends a PONG to every URL registered under the id. Registrations are
// keyed by URL. It stands in for a CCU only to exercise the tool; it
// witnesses nothing about one.
type fakeProcess struct {
	mu      sync.Mutex
	inv     value.Array
	reg     map[string]string
	methods []string
}

func newFakeProcess() *fakeProcess {
	var inv value.Array
	for _, d := range []string{"AAA0000001", "AAA0000002", "AAA0000003", "AAA0000004"} {
		for _, a := range []string{d, d + ":1"} {
			inv = append(inv, value.Struct{Members: []value.Member{
				{Name: "ADDRESS", Value: value.String(a)}, {Name: "VERSION", Value: value.Int(1)},
			}})
		}
	}
	return &fakeProcess{inv: inv, reg: map[string]string{}}
}

func (f *fakeProcess) client(url string) *xmlrpc.Client {
	c, err := xmlrpc.NewClient(url)
	if err != nil {
		panic(err)
	}
	return c
}

func (f *fakeProcess) mux() *hmrpc.Mux {
	m := hmrpc.NewMux()
	note := func(method string) {
		f.mu.Lock()
		f.methods = append(f.methods, method)
		f.mu.Unlock()
	}
	m.Handle("listDevices", func(context.Context, []value.Value) (value.Value, error) {
		note("listDevices")
		return f.inv, nil
	})
	m.Handle("init", func(ctx context.Context, p []value.Value) (value.Value, error) {
		note("init")
		url, _ := value.AsString(p[0])
		if len(p) < 2 {
			f.mu.Lock()
			delete(f.reg, url)
			f.mu.Unlock()
			return value.String(""), nil
		}
		id, _ := value.AsString(p[1])
		f.mu.Lock()
		f.reg[url] = id
		f.mu.Unlock()
		c := f.client(url)
		got, err := c.Call(ctx, "listDevices", value.String(id))
		if err != nil {
			return nil, err
		}
		have := map[string]bool{}
		arr, _ := value.AsArray(got)
		for _, d := range arr {
			a, _ := value.Field[value.String](d, "ADDRESS")
			have[string(a)] = true
		}
		var missing value.Array
		for _, d := range f.inv {
			a, _ := value.Field[value.String](d, "ADDRESS")
			if !have[string(a)] {
				missing = append(missing, d)
			}
		}
		if len(missing) > 0 {
			if _, err := c.Call(ctx, "newDevices", value.String(id), missing); err != nil {
				return nil, err
			}
		}
		return value.String(""), nil
	})
	m.Handle("ping", func(ctx context.Context, p []value.Value) (value.Value, error) {
		note("ping")
		id, _ := value.AsString(p[0])
		f.mu.Lock()
		var urls []string
		for u, i := range f.reg {
			if i == id {
				urls = append(urls, u)
			}
		}
		f.mu.Unlock()
		for _, u := range urls {
			_, _ = f.client(u).Call(ctx, "event", value.String(id), value.String("CENTRAL"), value.String("PONG"), value.String(id))
		}
		return value.Bool(true), nil
	})
	return m
}

func TestKnownKeepsEveryOtherDeviceWithItsChannels(t *testing.T) {
	f := newFakeProcess()
	half := known(f.inv, true)
	got := make([]string, 0, len(half))
	for _, d := range half {
		a, _ := value.Field[value.String](d, "ADDRESS")
		v, err := value.Field[value.Int](d, "VERSION")
		if err != nil || v != 1 {
			t.Errorf("%s: VERSION %v, %v", a, v, err)
		}
		got = append(got, string(a))
	}
	want := []string{"AAA0000001", "AAA0000001:1", "AAA0000003", "AAA0000003:1"}
	if !slices.Equal(got, want) {
		t.Fatalf("half %v, want %v", got, want)
	}
	if n := len(known(f.inv, false)); n != len(f.inv) {
		t.Fatalf("full inventory has %d of %d entries", n, len(f.inv))
	}
}

// TestCallbackProbesRecordTimedRoundsAgainstAProcess runs the three probe
// rounds against a fake process and checks what the tool records: which
// calls it sends, which callbacks each receiver got, and that every
// recorded exchange carries its time.
func TestCallbackProbesRecordTimedRoundsAgainstAProcess(t *testing.T) {
	f := newFakeProcess()
	srv := httptest.NewServer(xmlrpc.NewServer(f.mux()))
	defer srv.Close()
	r := newRun()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	r.ctx = ctx
	tgt := cbTarget{iface: "HmIP-RF", url: srv.URL + "/"}
	if err := r.callbackProbes("127.0.0.1", []cbTarget{tgt}); err != nil {
		t.Fatal(err)
	}
	names := map[string]*Exchange{}
	for _, e := range r.out {
		names[e.Protocol+" "+e.Name] = e
		if e.AtMillis == nil {
			t.Errorf("%s %s carries no time", e.Protocol, e.Name)
		}
	}
	for _, n := range []string{
		"xmlrpc half_init", "xmlrpc half_deinit",
		"callback-xmlrpc half_listDevices", "callback-xmlrpc half_newDevices",
		"xmlrpc twourls_init_a", "xmlrpc twourls_init_b", "xmlrpc twourls_ping",
		"xmlrpc twourls_deinit_a", "xmlrpc twourls_ping_after_deinit_a", "xmlrpc twourls_deinit_b",
		"callback-xmlrpc twourls_a_event", "callback-xmlrpc twourls_b_event", "callback-xmlrpc twourls_b_event_2",
		"xmlrpc unregistered_ping", "xmlrpc unregistered_deinit",
	} {
		if names[n] == nil {
			t.Errorf("%s not recorded", n)
		}
	}
	// The fake keys by URL, so the first receiver gets the first PONG
	// only, and a receiver that knows everything is sent no newDevices.
	for _, n := range []string{"callback-xmlrpc twourls_a_event_2", "callback-xmlrpc twourls_a_newDevices", "callback-xmlrpc twourls_b_newDevices"} {
		if names[n] != nil {
			t.Errorf("%s recorded", n)
		}
	}
	for _, e := range r.out {
		if e.Protocol == "callback-xmlrpc" && len(e.Name) > 13 && e.Name[:13] == "unregistered_" {
			t.Errorf("the unregistered receiver was called: %s", e.Name)
		}
	}
	if a, b := *names["callback-xmlrpc half_listDevices"].AtMillis, *names["xmlrpc half_init"].AtMillis; a > b {
		t.Errorf("listDevices at %d ms after the init answer at %d ms", a, b)
	}
	if len(r.pending) == 0 {
		t.Error("the inventory's addresses were not handed to the anonymiser")
	}
	for _, m := range f.methods {
		if m != "init" && m != "ping" && m != "listDevices" {
			t.Errorf("the tool sent %s", m)
		}
	}
}

func TestNoAuthSendsNoCredentials(t *testing.T) {
	var sawAuth bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _, sawAuth = req.BasicAuth()
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()
	r := newRun()
	r.ctx = context.Background()
	r.user, r.pass = "u", "p"
	r.noAuth([]cbTarget{{iface: "HmIP-RF", url: srv.URL + "/"}})
	if sawAuth {
		t.Fatal("credentials sent")
	}
	if len(r.out) != 1 || r.out[0].Status != http.StatusUnauthorized || r.out[0].Name != "noauth_system.listMethods" {
		t.Fatalf("recorded %+v", r.out)
	}
}
