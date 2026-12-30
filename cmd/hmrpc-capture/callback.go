// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// callbackMethods are the calls the callback part sends besides reads:
// init registers or removes this tool as a callback client, and ping asks
// the process for a CENTRAL/PONG event. init changes the process's callback
// table, so the part runs only when named with -only.
var callbackMethods = map[string]bool{"init": true, "ping": true}

// perMethodLimit caps how many callbacks of one method are kept per
// target, so a busy installation's event stream does not flood the corpus.
const perMethodLimit = 8

// cuxdWrite is one value the callback part sets on a CUxD channel while a
// receiver is registered, so the corpus holds the events a change causes.
type cuxdWrite struct {
	name, address, parameter string
	v                        value.Value
}

// cuxdWrites switch the virtual CUxD devices created for these captures
// (type 40: a switch, a dimmer and a blind actuator) and set each back to
// off or 0 afterwards. guardCUxDWrite refuses any other target.
var cuxdWrites = []cuxdWrite{
	{"setValue_switch_on", "CUX4000001:1", "STATE", value.Bool(true)},
	{"setValue_switch_off", "CUX4000001:1", "STATE", value.Bool(false)},
	{"setValue_dimmer_half", "CUX4000002:1", "LEVEL", value.Double(0.5)},
	{"setValue_dimmer_off", "CUX4000002:1", "LEVEL", value.Double(0)},
	{"setValue_blind_third", "CUX4000003:1", "LEVEL", value.Double(0.3)},
	{"setValue_blind_closed", "CUX4000003:1", "LEVEL", value.Double(0)},
}

// guardCUxDWrite panics unless w names the address and parameter of one of
// cuxdWrites; the value is not checked.
func guardCUxDWrite(w cuxdWrite) {
	for _, ok := range cuxdWrites {
		if ok.address == w.address && ok.parameter == w.parameter {
			return
		}
	}
	panic("hmrpc-capture: no CUxD write sanctioned for " + w.address + " " + w.parameter)
}

// cbTarget is one interface process the callback part registers with: url
// is its XML-RPC endpoint, or, with bin set, the host:port of its BIN-RPC
// listener (CUxD).
type cbTarget struct {
	iface, url string
	bin        bool
	// writes runs cuxdWrites while the BIN-RPC receiver is registered.
	writes bool
}

// callbacks registers a local XML-RPC and a local BIN-RPC receiver with
// each target in turn, records the callbacks the process sends, triggers a
// PONG event with ping, and deregisters again.
func (r *run) callbacks(host string, targets []cbTarget) error {
	local, err := localAddr(r.ctx, host)
	if err != nil {
		return err
	}
	r.anon.Add(local)
	for _, t := range targets {
		for _, rxProto := range []string{"xmlrpc", "binrpc"} {
			if err := r.over(); err != nil {
				return err
			}
			r.callbackRound(t, local, rxProto)
		}
	}
	return nil
}

// localAddr is the address of this host on the route to host.
func localAddr(ctx context.Context, host string) (string, error) {
	var d net.Dialer
	c, err := d.DialContext(ctx, "udp", net.JoinHostPort(host, "80"))
	if err != nil {
		return "", err
	}
	defer func() { _ = c.Close() }()
	ua, ok := c.LocalAddr().(*net.UDPAddr)
	if !ok {
		return "", fmt.Errorf("local address %v is not UDP", c.LocalAddr())
	}
	return ua.IP.String(), nil
}

// cbRecorder is the callback handler; it only feeds addresses and
// descriptions to the anonymiser and marks activity. The bytes are recorded
// at the transport.
type cbRecorder struct {
	callback.Unimplemented
	r    *run
	last atomic.Int64
	// known is the listDevices answer: the devices this receiver claims to
	// know already. Empty unless a probe round sets it.
	known []value.Value
}

func (h *cbRecorder) touch() { h.last.Store(time.Now().UnixNano()) }

func (h *cbRecorder) Event(_ context.Context, _, address, parameter string, v value.Value) error {
	h.touch()
	h.r.mu.Lock()
	defer h.r.mu.Unlock()
	// CENTRAL (HmIP-RF: CENTRAL:<n>) is the address a process uses for
	// its own events, PONG for one: a protocol word, not a device.
	if dev, _, _ := strings.Cut(address, ":"); dev != "CENTRAL" {
		h.r.addWithChannel(address)
	}
	// A process sends the PONG of every registered client's ping to all
	// clients; another client's interface id names that client's
	// installation.
	if s, ok := v.(value.String); ok && parameter == "PONG" && !strings.HasPrefix(string(s), "hmrpc-capture-") {
		h.r.pending[string(s)] = true
	}
	h.r.collect(v)
	return nil
}

func (h *cbRecorder) NewDevices(_ context.Context, _ string, d []value.Value) error {
	h.touch()
	h.r.mu.Lock()
	defer h.r.mu.Unlock()
	h.r.collect(value.Array(d))
	return nil
}

func (h *cbRecorder) ListDevices(context.Context, string) ([]value.Value, error) {
	h.touch()
	if h.known == nil {
		return []value.Value{}, nil
	}
	return h.known, nil
}

func (h *cbRecorder) addresses(as []string) error {
	h.touch()
	h.r.mu.Lock()
	defer h.r.mu.Unlock()
	for _, a := range as {
		h.r.addWithChannel(a)
	}
	return nil
}

func (h *cbRecorder) DeleteDevices(_ context.Context, _ string, as []string) error {
	return h.addresses(as)
}

func (h *cbRecorder) ReaddedDevice(_ context.Context, _ string, as []string) error {
	return h.addresses(as)
}

func (h *cbRecorder) UpdateDevice(_ context.Context, _, a string, _ int) error {
	return h.addresses([]string{a})
}

func (h *cbRecorder) ReplaceDevice(_ context.Context, _, o, n string) error {
	return h.addresses([]string{o, n})
}

func (h *cbRecorder) FirmwareUpdateStatusChanged(_ context.Context, _, a string, _ int) error {
	return h.addresses([]string{a})
}

func (h *cbRecorder) Error(context.Context, string, int, string) { h.touch() }

// waitQuiet returns once no callback has arrived for quiet, after maxWait, or
// when the run is over.
func (h *cbRecorder) waitQuiet(quiet, maxWait time.Duration) {
	end := time.Now().Add(maxWait)
	for time.Now().Before(end) && h.r.ctx.Err() == nil {
		if time.Since(time.Unix(0, h.last.Load())) > quiet {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// callbackRound runs one registration of a receiver speaking proto.
func (r *run) callbackRound(t cbTarget, local, rxProto string) {
	h := &cbRecorder{r: r}
	h.touch()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.WithoutCancel(r.ctx), "tcp", net.JoinHostPort(local, "0"))
	if err != nil {
		panic(err)
	}
	ta, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		panic(fmt.Sprintf("listener address %v is not TCP", ln.Addr()))
	}
	port := ta.Port
	var url string
	var stop func() []*Exchange
	if rxProto == "xmlrpc" {
		url = fmt.Sprintf("http://%s:%d/", local, port)
		stop = r.serveXML(ln, h, nil)
	} else {
		url = fmt.Sprintf("xmlrpc_bin://%s:%d", local, port)
		stop = r.serveBin(ln, h)
	}
	target := t.iface
	id := "hmrpc-capture-" + t.iface
	ctl := r.control(t)
	call := func(name, method string, params ...value.Value) error {
		if !callbackMethods[method] {
			panic("hmrpc-capture: " + method + " is not a callback method")
		}
		ctx, cancel := r.callbackCall(method, params)
		e, err := ctl(ctx, method, params...)
		cancel()
		proto := "xmlrpc"
		if t.bin {
			proto = "binrpc"
		}
		r.keep(e, proto, target, name+"_"+rxProto, method, err)
		return err
	}
	func() {
		// init with the URL alone removes the registration again, whatever
		// happened in between; an init without an answer may have registered.
		defer func() { _ = call("deinit", "init", value.String(url)) }()
		if err := call("init", "init", value.String(url), value.String(id)); err != nil {
			return
		}
		h.waitQuiet(5*time.Second, 90*time.Second)
		if call("ping", "ping", value.String(id)) == nil {
			h.waitQuiet(3*time.Second, 15*time.Second)
		}
		if t.writes && rxProto == "binrpc" {
			r.cuxdWrites(t, ctl, h)
		}
	}()
	h.waitQuiet(2*time.Second, 5*time.Second)
	for _, e := range limitPerMethod("", stop()) {
		e.Protocol, e.Target = "callback-"+rxProto, target
		r.out = append(r.out, e)
		fmt.Fprintf(os.Stderr, "%-16s %-15s %-32s %7d bytes\n", e.Protocol, target, e.Name, len(e.req))
	}
}

// callbackCall is the context of one init or ping. init with the URL alone
// removes a registration, so it is sent also when the run is over.
func (r *run) callbackCall(method string, params []value.Value) (context.Context, context.CancelFunc) {
	if method == "init" && len(params) == 1 {
		return r.closing()
	}
	return context.WithTimeout(r.ctx, callTimeout)
}

// control returns the recorded call path to t's process: XML-RPC through
// the shared recorder, or BIN-RPC through a tapped connection.
func (r *run) control(t cbTarget) func(ctx context.Context, method string, params ...value.Value) (*Exchange, error) {
	if !t.bin {
		c, err := xmlrpc.NewClient(t.url, xmlrpc.WithHTTPClient(&http.Client{Transport: &r.rec, Timeout: time.Minute}),
			xmlrpc.WithBasicAuth(r.user, r.pass), xmlrpc.WithInterface(t.iface))
		if err != nil {
			panic(err)
		}
		return func(ctx context.Context, method string, params ...value.Value) (*Exchange, error) {
			_, err := c.Call(ctx, method, params...)
			return r.rec.take(), err
		}
	}
	c, tap := tappedBinClient(t.iface, t.url)
	return func(ctx context.Context, method string, params ...value.Value) (*Exchange, error) {
		_, err := c.Call(ctx, method, params...)
		return tap.take(), err
	}
}

// closes reports whether w sets its device back to off or 0.
func (w cuxdWrite) closes() bool {
	return w.v == value.Bool(false) || w.v == value.Double(0)
}

// cuxdWrites sets each sanctioned value through ctl and waits for the
// events it causes. When the run is over it switches nothing on any more, and
// what is on is still set back.
func (r *run) cuxdWrites(t cbTarget, ctl func(context.Context, string, ...value.Value) (*Exchange, error), h *cbRecorder) {
	for _, w := range cuxdWrites {
		guardCUxDWrite(w)
		if !w.closes() && r.ctx.Err() != nil {
			return
		}
		ctx, cancel := r.closing()
		e, err := ctl(ctx, "setValue", value.String(w.address), value.String(w.parameter), w.v)
		cancel()
		r.keep(e, "binrpc", t.iface, w.name, "setValue", err)
		h.waitQuiet(2*time.Second, 10*time.Second)
	}
}

// limitPerMethod keeps the first perMethodLimit exchanges of each method
// and names them prefix+method, prefix+method_2, ….
func limitPerMethod(prefix string, in []*Exchange) []*Exchange {
	seen := map[string]int{}
	var out []*Exchange
	for _, e := range in {
		seen[e.Method]++
		n := seen[e.Method]
		if n > perMethodLimit {
			continue
		}
		e.Name = prefix + e.Method
		if n > 1 {
			e.Name = fmt.Sprintf("%s%s_%d", prefix, e.Method, n)
		}
		out = append(out, e)
	}
	return out
}

var methodNameTag = regexp.MustCompile(`<methodName>([^<]*)</methodName>`)

// serveXML serves callbacks over XML-RPC and records each request and
// answer; stop shuts the server down and returns the exchanges in arrival
// order. With clock set, each exchange carries the time its request
// arrived.
func (r *run) serveXML(ln net.Listener, h *cbRecorder, clock func() *int64) (stop func() []*Exchange) {
	srv := xmlrpc.NewServer(callback.NewMux(h))
	var mu sync.Mutex
	var got []*Exchange
	hs := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var at *int64
		if clock != nil {
			at = clock()
		}
		body, _ := io.ReadAll(io.LimitReader(req.Body, 64<<20))
		req.Body = io.NopCloser(bytes.NewReader(body))
		tw := &teeWriter{ResponseWriter: w}
		srv.ServeHTTP(tw, req)
		method := "unknown"
		if m := methodNameTag.FindSubmatch(body); m != nil {
			method = string(m[1])
		}
		mu.Lock()
		got = append(got, &Exchange{Method: method, Status: tw.status(), ContentType: req.Header.Get("Content-Type"), AtMillis: at, req: body, resp: tw.buf.Bytes()})
		mu.Unlock()
	})}
	go func() { _ = hs.Serve(ln) }()
	return func() []*Exchange {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = hs.Shutdown(ctx)
		mu.Lock()
		defer mu.Unlock()
		return got
	}
}

type teeWriter struct {
	http.ResponseWriter
	buf  bytes.Buffer
	code int
}

func (t *teeWriter) WriteHeader(code int) { t.code = code; t.ResponseWriter.WriteHeader(code) }

func (t *teeWriter) Write(p []byte) (int, error) {
	t.buf.Write(p)
	return t.ResponseWriter.Write(p)
}

func (t *teeWriter) status() int {
	if t.code == 0 {
		return http.StatusOK
	}
	return t.code
}

// tapListener hands out connections whose bytes are recorded.
type tapListener struct {
	net.Listener
	mu   sync.Mutex
	taps []*binTap
}

func (l *tapListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	t := &binTap{}
	l.mu.Lock()
	l.taps = append(l.taps, t)
	l.mu.Unlock()
	return tapConn{Conn: c, rec: t}, nil
}

// serveBin serves callbacks over BIN-RPC and records the raw frames of
// every connection; stop pairs each request frame with the answer frame
// that followed it.
func (r *run) serveBin(ln net.Listener, h *cbRecorder) (stop func() []*Exchange) {
	tl := &tapListener{Listener: ln}
	srv := binrpc.NewServer(callback.NewMux(h))
	go func() { _ = srv.Serve(tl) }()
	return func() []*Exchange {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		tl.mu.Lock()
		defer tl.mu.Unlock()
		var got []*Exchange
		for _, t := range tl.taps {
			t.mu.Lock()
			reqs, resps := splitFrames(t.rd.Bytes()), splitFrames(t.wr.Bytes())
			t.mu.Unlock()
			for i, q := range reqs {
				e := &Exchange{Method: binMethod(q), req: bytes.Clone(q)}
				if i < len(resps) {
					e.resp = bytes.Clone(resps[i])
				}
				got = append(got, e)
			}
		}
		return got
	}
}

// splitFrames cuts a BIN-RPC byte stream into its messages: an 8-byte
// header 'B' 'i' 'n' <type> <payload length u32>, then the payload. A
// truncated tail is kept as the last element.
func splitFrames(b []byte) [][]byte {
	var out [][]byte
	for len(b) >= 8 && bytes.HasPrefix(b, []byte("Bin")) {
		n := 8 + int(binary.BigEndian.Uint32(b[4:8]))
		if n > len(b) {
			break
		}
		out = append(out, b[:n])
		b = b[n:]
	}
	if len(b) > 0 {
		out = append(out, b)
	}
	return out
}

// binMethod reads the method name of a request frame; a peer that sent
// something other than BIN-RPC (an HTTP request, for one) is recorded as
// not_binrpc.
func binMethod(f []byte) string {
	if !bytes.HasPrefix(f, []byte("Bin")) {
		return "not_binrpc"
	}
	if len(f) < 12 {
		return "unknown"
	}
	n := int(binary.BigEndian.Uint32(f[8:12]))
	if 12+n > len(f) {
		return "unknown"
	}
	return string(f[12 : 12+n])
}
