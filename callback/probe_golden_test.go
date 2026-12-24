// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package callback_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/hmrpctest"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// The timed callback probes of cmd/hmrpc-capture (-only cbprobe) ran three
// rounds against each XML-RPC interface process of a test CCU: "half" (the
// receiver claims half of the inventory), "twourls" (two receivers under
// one interface id, a ping before and one after the first is removed) and
// "unregistered" (ping and deinit of an id and a URL never registered).
// Each exchange carries the milliseconds since the round's first init.

var probeTargets = []string{"BidCoS-RF", "HmIP-RF", "VirtualDevices"}

// probeRound returns the exchanges of one probe round against target,
// control calls (protocol xmlrpc) and callbacks alike.
func probeRound(t *testing.T, target, round string) []hmrpctest.Exchange {
	t.Helper()
	all, err := hmrpctest.Exchanges()
	if err != nil {
		t.Fatal(err)
	}
	var out []hmrpctest.Exchange
	for i := range all {
		e := all[i]
		if e.Target == target && e.AtMillis != nil && strings.HasPrefix(e.Name, round+"_") &&
			(e.Protocol == "xmlrpc" || e.Protocol == "callback-xmlrpc") {
			out = append(out, e)
		}
	}
	if len(out) == 0 {
		t.Fatalf("%s: no %s probe round", target, round)
	}
	return out
}

func find(es []hmrpctest.Exchange, protocol, name string) *hmrpctest.Exchange {
	for i := range es {
		if es[i].Protocol == protocol && es[i].Name == name {
			return &es[i]
		}
	}
	return nil
}

func decodeCall(t *testing.T, e hmrpctest.Exchange) *xmlrpc.MethodCall {
	t.Helper()
	mc, err := xmlrpc.DecodeCall(bytes.NewReader(mustBytes(t, e.Request)))
	if err != nil {
		t.Fatalf("%s/%s: %v", e.Target, e.Name, err)
	}
	return mc
}

func decodeAnswer(t *testing.T, e hmrpctest.Exchange) value.Value {
	t.Helper()
	mr, err := xmlrpc.DecodeResponse(bytes.NewReader(mustBytes(t, e.Response)))
	if err != nil || mr.Fault != nil || len(mr.Params) != 1 {
		t.Fatalf("%s/%s: answer %+v, %v", e.Target, e.Name, mr, err)
	}
	return mr.Params[0]
}

// knownList answers listDevices with whatever the probe's receiver
// answered, so the replay can compare bytes.
type knownList struct {
	callback.Unimplemented
	list []value.Value
}

func (k *knownList) ListDevices(context.Context, string) ([]value.Value, error) { return k.list, nil }

// TestGoldenProbeCallbacksReplay sends every callback of the probe rounds
// through the server again; each must be answered with the bytes the
// process accepted.
func TestGoldenProbeCallbacksReplay(t *testing.T) {
	h := &knownList{}
	srv := xmlrpc.NewServer(callback.NewMux(h))
	n := 0
	for _, e := range goldenOf(t, "callback-xmlrpc") {
		if e.AtMillis == nil {
			continue
		}
		n++
		h.list = nil
		if e.Method == "listDevices" {
			arr, err := value.AsArray(decodeAnswer(t, e))
			if err != nil {
				t.Fatal(err)
			}
			h.list = arr
		}
		req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(mustBytes(t, e.Request)))
		req.Header.Set("Content-Type", e.ContentType)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if want := mustBytes(t, e.Response); rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), want) {
			t.Errorf("%s/%s: status %d, answer\n%s\nwant\n%s", e.Target, e.Name, rec.Code, rec.Body.Bytes(), want)
		}
	}
	if n == 0 {
		t.Fatal("no probe callbacks")
	}
}

// TestGoldenProbeInitAnswerOrder pins when each process asks for the
// client's devices, measured against the init answer: rfd asks for
// system.listMethods and listDevices before it answers; HmIP-RF answers
// first and then asks and announces; VirtualDevices asks, announces and
// calls setReadyConfig before it answers.
func TestGoldenProbeInitAnswerOrder(t *testing.T) {
	type when struct {
		method string
		before bool
	}
	cases := map[string][]when{
		"BidCoS-RF":      {{"system.listMethods", true}, {"listDevices", true}},
		"HmIP-RF":        {{"listDevices", false}, {"newDevices", false}},
		"VirtualDevices": {{"listDevices", true}, {"newDevices", true}, {"setReadyConfig", true}},
	}
	for _, target := range probeTargets {
		for _, round := range []string{"half", "twourls"} {
			es := probeRound(t, target, round)
			initName, cbPrefix := round+"_init", round+"_"
			if round == "twourls" {
				initName, cbPrefix = round+"_init_a", round+"_a_"
			}
			initAns := find(es, "xmlrpc", initName)
			if initAns == nil || initAns.Error != "" {
				t.Fatalf("%s: %s %+v", target, initName, initAns)
			}
			for _, w := range cases[target] {
				cb := find(es, "callback-xmlrpc", cbPrefix+w.method)
				if cb == nil {
					t.Errorf("%s/%s: no %s", target, round, w.method)
					continue
				}
				if before := *cb.AtMillis < *initAns.AtMillis; before != w.before {
					t.Errorf("%s/%s: %s at %d ms, init answered at %d ms", target, round, w.method, *cb.AtMillis, *initAns.AtMillis)
				}
			}
		}
	}
}

func addressCount(t *testing.T, v value.Value) int {
	t.Helper()
	arr, err := value.AsArray(v)
	if err != nil {
		t.Fatal(err)
	}
	return len(arr)
}

// TestGoldenProbeNewDevicesAfterAKnownList pins what each process
// announces after a non-empty listDevices answer. rfd announces exactly the
// devices, with their channels, that the answer left out, and nothing when
// it listed them all. HmIP-RF and VirtualDevices announce their whole
// inventory whether the client claimed half of it or all of it.
func TestGoldenProbeNewDevicesAfterAKnownList(t *testing.T) {
	for _, target := range probeTargets {
		half, two := probeRound(t, target, "half"), probeRound(t, target, "twourls")
		known := addressCount(t, decodeAnswer(t, *find(two, "callback-xmlrpc", "twourls_a_listDevices")))
		claimed := addressCount(t, decodeAnswer(t, *find(half, "callback-xmlrpc", "half_listDevices")))
		if claimed >= known {
			t.Fatalf("%s: the half round claimed %d of %d entries", target, claimed, known)
		}
		if target == "BidCoS-RF" {
			if nd := find(two, "callback-xmlrpc", "twourls_a_newDevices"); nd != nil {
				t.Errorf("BidCoS-RF announced devices the client listed: %s", nd.Name)
			}
			nd := find(half, "callback-xmlrpc", "half_newDevices")
			if nd == nil {
				t.Fatal("BidCoS-RF announced none of the devices the client left out")
			}
			if got := addressCount(t, decodeCall(t, *nd).Params[1]); got != known-claimed {
				t.Errorf("BidCoS-RF: %d descriptions, %d left out", got, known-claimed)
			}
			continue
		}
		for _, nd := range []*hmrpctest.Exchange{find(half, "callback-xmlrpc", "half_newDevices"), find(two, "callback-xmlrpc", "twourls_a_newDevices")} {
			if nd == nil {
				t.Errorf("%s: no newDevices", target)
				continue
			}
			if got := addressCount(t, decodeCall(t, *nd).Params[1]); got != known {
				t.Errorf("%s/%s: %d descriptions, inventory %d", target, nd.Name, got, known)
			}
		}
	}
}

// ownPong reports whether callback e carries the PONG of id, sent bare
// (HmIP-RF, VirtualDevices) or inside a system.multicall (rfd).
func ownPong(t *testing.T, e hmrpctest.Exchange, id string) bool {
	t.Helper()
	mc := decodeCall(t, e)
	calls := [][]value.Value{mc.Params}
	if mc.Method == "system.multicall" {
		calls = nil
		arr, _ := value.AsArray(mc.Params[0])
		for _, c := range arr {
			if m, _ := value.Field[value.String](c, "methodName"); m != "event" {
				continue
			}
			p, _ := value.Field[value.Array](c, "params")
			calls = append(calls, p)
		}
	} else if mc.Method != "event" {
		return false
	}
	for _, p := range calls {
		if len(p) == 4 && p[2] == value.String("PONG") && p[3] == value.String(id) {
			return true
		}
	}
	return false
}

// TestGoldenProbeSameIDOnTwoURLs pins what a second init under the same
// interface id does. rfd keeps both URLs: the first ping's PONG reaches
// both receivers, and after the first URL is removed the second still
// gets its PONG. HmIP-RF and VirtualDevices keep only the latest URL: the
// first receiver gets no PONG of its id, and removing its URL afterwards
// does not remove the second.
func TestGoldenProbeSameIDOnTwoURLs(t *testing.T) {
	want := map[string][2][]string{
		"BidCoS-RF":      {{"a", "b"}, {"b"}},
		"HmIP-RF":        {{"b"}, {"b"}},
		"VirtualDevices": {{"b"}, {"b"}},
	}
	for _, target := range probeTargets {
		es := probeRound(t, target, "twourls")
		id := "hmrpc-capture-twourls-" + target
		deinitA := find(es, "xmlrpc", "twourls_deinit_a")
		if deinitA == nil {
			t.Fatalf("%s: no deinit_a", target)
		}
		var got [2][]string
		for _, e := range es {
			if e.Protocol != "callback-xmlrpc" || !ownPong(t, e, id) {
				continue
			}
			i := 0
			if *e.AtMillis > *deinitA.AtMillis {
				i = 1
			}
			rx := strings.SplitN(strings.TrimPrefix(e.Name, "twourls_"), "_", 2)[0]
			if !slices.Contains(got[i], rx) {
				got[i] = append(got[i], rx)
			}
		}
		for i := range got {
			slices.Sort(got[i])
			if !slices.Equal(got[i], want[target][i]) {
				t.Errorf("%s: ping %d reached %v, want %v", target, i+1, got[i], want[target][i])
			}
		}
	}
}

// TestGoldenProbeUnregisteredPingAndDeinit pins that every process accepts
// a ping under an id and an init removing a URL that were never
// registered, and calls nothing back.
func TestGoldenProbeUnregisteredPingAndDeinit(t *testing.T) {
	for _, target := range probeTargets {
		es := probeRound(t, target, "unregistered")
		for _, n := range []string{"unregistered_ping", "unregistered_deinit"} {
			e := find(es, "xmlrpc", n)
			if e == nil || e.Error != "" || e.Status != http.StatusOK {
				t.Errorf("%s: %s %+v", target, n, e)
			}
		}
		for _, e := range es {
			if e.Protocol == "callback-xmlrpc" {
				t.Errorf("%s: the unregistered receiver was called: %s", target, e.Name)
			}
		}
	}
}
