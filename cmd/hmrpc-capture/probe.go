// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// The callback probes (-only cbprobe) record how an interface process
// treats its callback table in the cases a plain registration does not
// reach. Every round is timed from its first control call, so the index
// shows the order of the callbacks against the init answer. Like the
// callback part they call init and ping, after one read of the inventory,
// and change nothing but the process's callback table.
//
//   - half: the receiver answers listDevices with half of the process's
//     own inventory; the process's newDevices shows what it sends for the
//     rest, and the timing shows when it asks against the init answer.
//   - twourls: two receivers register under the same interface id; two
//     pings, one before and one after the first is removed, show which
//     registrations the process keeps.
//   - unregistered: ping with an id and init with a URL that were never
//     registered.

// callbackProbes runs the three probe rounds against each target.
func (r *run) callbackProbes(host string, targets []cbTarget) error {
	local, err := localAddr(r.ctx, host)
	if err != nil {
		return err
	}
	r.anon.Add(local)
	for _, t := range targets {
		if t.bin {
			panic("hmrpc-capture: the callback probes speak XML-RPC only")
		}
		if err := r.over(); err != nil {
			return err
		}
		inv := r.inventory(t)
		if len(inv) == 0 {
			fmt.Fprintf(os.Stderr, "%s: no inventory, probes skipped\n", t.iface)
			continue
		}
		r.probeHalf(t, local, inv)
		r.probeTwoURLs(t, local, inv)
		r.probeUnregistered(t, local)
	}
	return nil
}

// inventory reads the process's listDevices answer; it is not kept as a
// fixture (the xml part records one), but its addresses are pseudonymised.
func (r *run) inventory(t cbTarget) value.Array {
	r.guard("listDevices")
	c, err := xmlrpc.NewClient(t.url, xmlrpc.WithHTTPClient(&http.Client{Transport: &r.rec, Timeout: time.Minute}),
		xmlrpc.WithBasicAuth(r.user, r.pass), xmlrpc.WithInterface(t.iface), xmlrpc.WithResponseLimit(64<<20))
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(r.ctx, callTimeout)
	v, err := c.Call(ctx, "listDevices")
	cancel()
	r.rec.take()
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: listDevices: %s\n", t.iface, errorClass(err))
		return nil
	}
	r.mu.Lock()
	r.collect(v)
	r.mu.Unlock()
	arr, _ := value.AsArray(v)
	return arr
}

// known reduces descriptions to the ADDRESS and VERSION members a
// listDevices answer carries. With half set it keeps every second device
// in the order the process listed them, together with that device's
// channels; which half is kept does not matter, only that the rest is
// missing.
func known(inv value.Array, half bool) []value.Value {
	keep := map[string]bool{}
	n := 0
	for _, d := range inv {
		a, err := value.Field[value.String](d, "ADDRESS")
		if err != nil || strings.Contains(string(a), ":") {
			continue
		}
		keep[string(a)] = !half || n%2 == 0
		n++
	}
	out := []value.Value{}
	for _, d := range inv {
		a, err := value.Field[value.String](d, "ADDRESS")
		if err != nil {
			continue
		}
		dev, _, _ := strings.Cut(string(a), ":")
		if !keep[dev] {
			continue
		}
		s := value.Struct{Members: []value.Member{{Name: "ADDRESS", Value: a}}}
		if v, err := value.Field[value.Int](d, "VERSION"); err == nil {
			s.Members = append(s.Members, value.Member{Name: "VERSION", Value: v})
		}
		out = append(out, s)
	}
	return out
}

// probeRound is one timed probe round against one process.
type probeRound struct {
	r     *run
	t     cbTarget
	local string
	name  string
	ctl   func(ctx context.Context, method string, params ...value.Value) (*Exchange, error)
	t0    atomic.Int64
	rx    []*probeRx
}

// probeRx is one local receiver of a round.
type probeRx struct {
	label string
	url   string
	h     *cbRecorder
	stop  func() []*Exchange
}

func (r *run) newRound(t cbTarget, local, name string) *probeRound {
	p := &probeRound{r: r, t: t, local: local, name: name, ctl: r.control(t)}
	p.t0.Store(time.Now().UnixNano())
	return p
}

// since is the time from the round's start, in milliseconds.
func (p *probeRound) since() *int64 {
	ms := time.Since(time.Unix(0, p.t0.Load())).Milliseconds()
	return &ms
}

// receiver starts a local XML-RPC receiver answering listDevices with k.
func (p *probeRound) receiver(label string, k []value.Value) *probeRx {
	var lc net.ListenConfig
	ln, err := lc.Listen(context.WithoutCancel(p.r.ctx), "tcp", net.JoinHostPort(p.local, "0"))
	if err != nil {
		panic(err)
	}
	ta, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		panic(fmt.Sprintf("listener address %v is not TCP", ln.Addr()))
	}
	rx := &probeRx{label: label, url: fmt.Sprintf("http://%s:%d/", p.local, ta.Port), h: &cbRecorder{r: p.r, known: k}}
	rx.h.touch()
	rx.stop = p.r.serveXML(ln, rx.h, p.since)
	p.rx = append(p.rx, rx)
	return rx
}

// start marks the round's time zero: call it right before the first control call.
func (p *probeRound) start() { p.t0.Store(time.Now().UnixNano()) }

// call sends one control call and records it with the time its answer
// arrived. It restarts every receiver's quiet period: a process may answer
// first and call back afterwards, so the wait that follows has to start at
// the answer, not at the last callback.
func (p *probeRound) call(name, method string, params ...value.Value) error {
	if !callbackMethods[method] {
		panic("hmrpc-capture: " + method + " is not a callback method")
	}
	ctx, cancel := p.r.callbackCall(method, params)
	e, err := p.ctl(ctx, method, params...)
	cancel()
	e.AtMillis = p.since()
	for _, rx := range p.rx {
		rx.h.touch()
	}
	p.r.keep(e, "xmlrpc", p.t.iface, p.name+"_"+name, method, err)
	return err
}

// quiet waits until no receiver of the round has seen a callback for q,
// or until maxWait has passed for each.
func (p *probeRound) quiet(q, maxWait time.Duration) {
	for _, rx := range p.rx {
		rx.h.waitQuiet(q, maxWait)
	}
}

// finish stops the receivers and keeps what each one was sent.
func (p *probeRound) finish() {
	for _, rx := range p.rx {
		prefix := p.name + "_"
		if rx.label != "" {
			prefix += rx.label + "_"
		}
		for _, e := range limitPerMethod(prefix, rx.stop()) {
			e.Protocol, e.Target = "callback-xmlrpc", p.t.iface
			p.r.out = append(p.r.out, e)
			fmt.Fprintf(os.Stderr, "%-16s %-15s %-40s %7d bytes at %d ms\n", e.Protocol, p.t.iface, e.Name, len(e.req), *e.AtMillis)
		}
	}
}

// probeHalf registers a receiver that knows half of the inventory.
func (r *run) probeHalf(t cbTarget, local string, inv value.Array) {
	p := r.newRound(t, local, "half")
	rx := p.receiver("", known(inv, true))
	id := "hmrpc-capture-half-" + t.iface
	p.start()
	if p.call("init", "init", value.String(rx.url), value.String(id)) == nil {
		p.quiet(5*time.Second, 90*time.Second)
	}
	_ = p.call("deinit", "init", value.String(rx.url))
	p.quiet(2*time.Second, 5*time.Second)
	p.finish()
}

// probeTwoURLs registers two receivers under one interface id and pings
// before and after the first is removed.
func (r *run) probeTwoURLs(t cbTarget, local string, inv value.Array) {
	p := r.newRound(t, local, "twourls")
	all := known(inv, false)
	a, b := p.receiver("a", all), p.receiver("b", all)
	id := "hmrpc-capture-twourls-" + t.iface
	p.start()
	if p.call("init_a", "init", value.String(a.url), value.String(id)) == nil {
		p.quiet(3*time.Second, 30*time.Second)
	}
	if p.call("init_b", "init", value.String(b.url), value.String(id)) == nil {
		p.quiet(3*time.Second, 30*time.Second)
	}
	if p.call("ping", "ping", value.String(id)) == nil {
		p.quiet(5*time.Second, 15*time.Second)
	}
	_ = p.call("deinit_a", "init", value.String(a.url))
	p.quiet(3*time.Second, 5*time.Second)
	if p.call("ping_after_deinit_a", "ping", value.String(id)) == nil {
		p.quiet(5*time.Second, 15*time.Second)
	}
	_ = p.call("deinit_b", "init", value.String(b.url))
	p.quiet(2*time.Second, 5*time.Second)
	p.finish()
}

// probeUnregistered pings with an id and deregisters a URL that were never
// registered; the receiver behind the URL records whether the process
// calls it anyway.
func (r *run) probeUnregistered(t cbTarget, local string) {
	p := r.newRound(t, local, "unregistered")
	rx := p.receiver("", nil)
	p.start()
	_ = p.call("ping", "ping", value.String("hmrpc-capture-unregistered-"+t.iface))
	_ = p.call("deinit", "init", value.String(rx.url))
	p.quiet(2*time.Second, 5*time.Second)
	p.finish()
}

// noAuth sends system.listMethods without credentials to each target, so
// the corpus holds what a CCU with authentication enabled answers.
func (r *run) noAuth(targets []cbTarget) {
	r.guard("system.listMethods")
	for _, t := range targets {
		c, err := xmlrpc.NewClient(t.url, xmlrpc.WithHTTPClient(&http.Client{Transport: &r.rec, Timeout: time.Minute}),
			xmlrpc.WithInterface(t.iface))
		if err != nil {
			panic(err)
		}
		ctx, cancel := context.WithTimeout(r.ctx, callTimeout)
		_, err = c.Call(ctx, "system.listMethods")
		cancel()
		r.keep(r.rec.take(), "xmlrpc", t.iface, "noauth_system.listMethods", "system.listMethods", err)
	}
}
