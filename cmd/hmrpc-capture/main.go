// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Command hmrpc-capture records the wire bytes a live CCU answers with and
// writes them, pseudonymised, as golden fixtures.
//
// By default it only reads: every call is on a fixed allowlist of read
// methods, and the faults it records come from reads of things that do not
// exist. Parts named with -only go further: callback and cbprobe register
// with init and send ping, cuxdwrite and write switch fixed test channels.
// The other parts (lite, noauth, tls, rega) read only as well.
//
//	go run ./cmd/hmrpc-capture -host 192.0.2.1 -cred ../ccu.cred -out hmrpctest/golden
//
// The credential file holds CCU_USER=… and CCU_PASS=… lines, for -only lite
// the box's token alone. The run aborts without writing anything when a string
// it replaced (address, name, credential, session id, host) survives in any
// fixture byte. Strings below three characters, numbers and protocol words are
// kept, and how many is printed, with the names of the members whose strings
// nothing marks as identifying: read those before a commit. A number is kept
// whatever it means, the value of a system variable among them.
//
// Ctrl-C ends the run: what it registered or switched is taken back first.
package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/internal/anon"
	"sukramj.dev/go-hmrpc/internal/latin1"
	"sukramj.dev/go-hmrpc/jsonrpc"
	"sukramj.dev/go-hmrpc/rega"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// readMethods is every method the reading parts may send. A method outside
// it is a programming error and stops the run before the call goes out.
var readMethods = map[string]bool{
	"system.listMethods": true, "system.multicall": true, "listDevices": true,
	"getDeviceDescription": true, "getParamsetDescription": true, "getParamset": true,
	"getValue": true, "getLinks": true, "getLinkPeers": true, "listBidcosInterfaces": true,
	"getServiceMessages": true, "getInstallMode": true, "getVersion": true,
	"Session.login": true, "Session.logout": true, "Interface.listInterfaces": true,
	"Room.getAll": true, "Subsection.getAll": true, "Program.getAll": true, "SysVar.getAll": true,
	"Device.listAllDetail": true, "CCU.getVersion": true, "Interface.getValue": true,
	"Interface.isPresent": true, "system.notAMethod": true, "ReGa.runScript": true,
}

// callTimeout bounds one call, so a peer that never answers costs one
// call, not the run.
const callTimeout = time.Minute

// maxRun bounds the whole run.
const maxRun = 10 * time.Minute

// readScript is the script the json part sends through ReGa.runScript; it
// writes a constant. The rega part has its own, regaScripts.
const readScript = `Write("ok");`

// Exchange is one recorded call.
type Exchange struct {
	Name        string `json:"name"`
	Protocol    string `json:"protocol"`
	Target      string `json:"target"`
	Method      string `json:"method"`
	Status      int    `json:"status,omitempty"`
	ContentType string `json:"content_type,omitempty"`
	Request     string `json:"request"`
	Response    string `json:"response"`
	Error       string `json:"error,omitempty"`
	// AtMillis is set by the callback probes only: milliseconds from the
	// round's first init request to the arrival of a callback request, or
	// to the arrival of a control call's answer.
	AtMillis  *int64 `json:"at_ms,omitempty"`
	req, resp []byte
}

type recorder struct {
	mu   sync.Mutex
	last *Exchange
}

// RoundTrip records the raw bodies of one HTTP exchange.
func (r *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	var body []byte
	if req.Body != nil {
		b, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		body = b
		req.Body = io.NopCloser(bytes.NewReader(b))
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(raw))
	r.mu.Lock()
	r.last = &Exchange{Status: resp.StatusCode, ContentType: resp.Header.Get("Content-Type"), req: body, resp: raw}
	r.mu.Unlock()
	return resp, nil
}

func (r *recorder) take() *Exchange {
	r.mu.Lock()
	defer r.mu.Unlock()
	e := r.last
	r.last = nil
	if e == nil {
		e = &Exchange{}
	}
	return e
}

// transport carries every recorded HTTP exchange. It trusts no
// certificate until -ca names one.
var transport http.RoundTripper = &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: x509.NewCertPool()}}

// caTransport trusts exactly the certificates in the PEM file at path. A
// CCU creates a self-signed certificate that names its own address (OpenCCU
// buildroot-external/overlay/base/etc/init.d/S50lighttpd:26-34 at 9d58fa6d), so
// passing that certificate is enough for the standard chain and host-name
// verification to succeed, and for nothing else to.
func caTransport(path string) (http.RoundTripper, error) {
	pem, err := os.ReadFile(path) //nolint:gosec // the operator names the file on the command line
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s holds no PEM certificate", path)
	}
	return &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}}, nil
}

// tapConn records the bytes of one BIN-RPC connection.
type tapConn struct {
	net.Conn
	rec *binTap
}

type binTap struct {
	mu     sync.Mutex
	wr, rd bytes.Buffer
}

func (c tapConn) Write(p []byte) (int, error) {
	c.rec.mu.Lock()
	c.rec.wr.Write(p)
	c.rec.mu.Unlock()
	return c.Conn.Write(p)
}

func (c tapConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.rec.mu.Lock()
	c.rec.rd.Write(p[:n])
	c.rec.mu.Unlock()
	return n, err
}

type run struct {
	// mu guards the anonymiser's pending set against the callback
	// handlers, which run on the receivers' goroutines.
	mu    sync.Mutex
	host  string
	user  string
	pass  string
	rec   recorder
	out   []*Exchange
	anon  *anon.Mapper
	ctx   context.Context
	stats map[string]int
	// vocab holds the words the wire grammar uses (member names, JSON
	// keys, tags, method names); a token equal to one is never replaced,
	// or the replacement would corrupt the document.
	vocab   map[string]bool
	pending map[string]bool
	skipped []string
	// unlisted holds the names of the members whose strings were kept because
	// nothing says that they identify anyone; write prints them for review.
	unlisted map[string]bool
}

func main() {
	host := flag.String("host", "", "CCU address")
	cred := flag.String("cred", "", "file with CCU_USER= and CCU_PASS= lines")
	out := flag.String("out", "hmrpctest/golden", "fixture directory")
	ca := flag.String("ca", "", "PEM file with the CCU's HTTPS certificate (needed for json)")
	only := flag.String("only", "xml,json", "comma-separated parts to capture: xml, bin (CUxD), json, callback (registers with init, sends ping, deregisters), cuxdwrite (with callback: switches the virtual CUxD test devices and back), write (switches the sanctioned channel on and off), tls (system.listMethods on the TLS ports and on ReGaHss's XML-RPC port; needs -ca), rega (read-only scripts through /tclrega.exe), cbprobe (callback probes: half-known inventory, two URLs under one id, ping and deinit unregistered; timed), noauth (system.listMethods without credentials), or lite alone (an openccu-lite box; -cred names its token file)")
	flag.Parse()
	if *ca != "" {
		t, err := caTransport(*ca)
		if err != nil {
			fmt.Fprintln(os.Stderr, "hmrpc-capture:", err)
			os.Exit(2)
		}
		transport = t
	}
	if err := capture(*host, *cred, *out, *only); err != nil {
		fmt.Fprintln(os.Stderr, "hmrpc-capture:", err)
		os.Exit(1)
	}
}

// runContext is the context of one run: it ends after maxRun, and with Ctrl-C or
// SIGTERM, so the run can take back on the CCU what it set up. A second signal
// ends the process at once.
func runContext() (context.Context, context.CancelFunc) {
	timed, cancel := context.WithTimeout(context.Background(), maxRun)
	ctx, stop := signal.NotifyContext(timed, os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop)
	return ctx, func() { stop(); cancel() }
}

// over is the error of a run that ended early, nil while it goes on. The calls
// after that point fail for this reason alone, so nothing of the run is kept.
func (r *run) over() error {
	if r.ctx.Err() == nil {
		return nil
	}
	return fmt.Errorf("the run ended early: %w; nothing written", context.Cause(r.ctx))
}

// closing is the context for a call that takes something back on the CCU, such
// as the removal of a registration or the final off. It is sent also when the
// run is over.
func (r *run) closing() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(r.ctx), callTimeout)
}

// pause waits for d, or until the run is over.
func (r *run) pause(d time.Duration) {
	select {
	case <-time.After(d):
	case <-r.ctx.Done():
	}
}

func capture(host, credFile, outDir, only string) error {
	if host == "" || credFile == "" {
		return errors.New("-host and -cred are required")
	}
	var user, pass, token string
	var err error
	if only == "lite" {
		token, err = readToken(credFile)
	} else {
		user, pass, err = readCred(credFile)
	}
	if err != nil {
		return err
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return err
	}
	ctx, cancel := runContext()
	defer cancel()
	r := &run{host: host, user: user, pass: pass, anon: anon.New(key), ctx: ctx, stats: map[string]int{}, vocab: map[string]bool{}, pending: map[string]bool{}}
	for _, w := range strings.Fields("methodCall methodResponse methodName params param value i4 int boolean string double dateTime.iso8601 base64 struct member name array data nil fault faultCode faultString result error id version jsonrpc code message true false null") {
		r.vocab[w] = true
	}
	for m := range readMethods {
		r.vocab[m] = true
	}
	// Interface names are protocol words too; the lite API lists them
	// under "name".
	for _, w := range []string{"BidCos-RF", "BidCoS-RF", "BidCos-Wired", "HmIP-RF", "HmIP-Wired", "VirtualDevices", "CUxD"} {
		r.vocab[w] = true
	}
	r.anon.Add(host)
	r.anon.AddFixed(token, "token")
	// Credentials travel only in the JSON-RPC login body, which has no
	// length prefix, so they are replaced outright.
	r.anon.AddFixed(pass, "password")
	r.anon.AddFixed(user, "user")
	on := func(part string) bool { return strings.Contains(","+only+",", ","+part+",") }
	if on("xml") {
		r.xml("BidCoS-RF", "http://"+host+":2001/")
		r.xml("HmIP-RF", "http://"+host+":2010/")
		r.xml("VirtualDevices", "http://"+host+":9292/groups")
	}
	if on("bin") {
		// CUxD's is the BIN-RPC listener the test CCU offers to the LAN. On
		// OpenCCU port 2001 is lighttpd proxying XML-RPC over HTTP to rfd
		// on port 32001 (OpenCCU
		// buildroot-external/overlay/base/etc/lighttpd/conf.d/webui_remoteapi.conf:118-126 at 9d58fa6d),
		// so a BIN-RPC frame sent there never gets an answer; 32001 itself
		// did not accept a connection from the LAN on the test CCU.
		r.bin("CUxD", net.JoinHostPort(host, "8701"))
	}
	if on("json") {
		r.json("https://" + host + "/api/homematic.cgi")
	}
	if on("lite") {
		if err := r.lite("http://"+host, token); err != nil {
			return err
		}
	}
	if on("callback") {
		err := r.callbacks(host, []cbTarget{
			{"BidCoS-RF", "http://" + host + ":2001/", false, false},
			{"BidCos-Wired", "http://" + host + ":2000/", false, false},
			{"HmIP-RF", "http://" + host + ":2010/", false, false},
			{"VirtualDevices", "http://" + host + ":9292/groups", false, false},
			{"CUxD", net.JoinHostPort(host, "8701"), true, on("cuxdwrite")},
		})
		if err != nil {
			return err
		}
	}
	probeTargets := []cbTarget{
		{"BidCoS-RF", "http://" + host + ":2001/", false, false},
		{"HmIP-RF", "http://" + host + ":2010/", false, false},
		{"VirtualDevices", "http://" + host + ":9292/groups", false, false},
	}
	if on("cbprobe") {
		if err := r.callbackProbes(host, probeTargets); err != nil {
			return err
		}
	}
	if on("noauth") {
		r.noAuth(probeTargets)
	}
	if on("write") {
		r.writeSwitch("http://" + host + ":2010/")
	}
	if on("tls") {
		r.tlsListMethods([][2]string{
			{"BidCoS-RF", "https://" + host + ":42001/"},
			{"HmIP-RF", "https://" + host + ":42010/"},
			{"VirtualDevices", "https://" + host + ":49292/groups"},
			{"ReGaHss", "http://" + host + ":1999/"},
			{"ReGaHss", "https://" + host + ":41999/"},
		})
	}
	if on("rega") {
		r.regaRuns("ReGaHss", "http://"+host+":8181")
	}
	if err := r.over(); err != nil {
		return err
	}
	r.flush()
	return r.write(outDir)
}

var numeric = regexp.MustCompile(`^[-+]?\d+(\.\d+)?([eE][-+]?\d+)?$`)

// flush hands every pending token that is safe to replace to the mapper.
// An address is always replaced. Any other token is kept when it is a word
// of the grammar, a number, or shorter than three bytes; those are listed
// for review. A network address goes to the mapper from wherever it stands in
// an exchange.
func (r *run) flush() {
	for _, e := range r.out {
		r.collectNetwork(e.req)
		r.collectNetwork(e.resp)
	}
	for t := range r.pending {
		if serial.MatchString(t) && strings.ContainsAny(t, "0123456789") {
			// An address, even when it reads as a number. Only the device
			// part is replaced: the channel number is structure, and a
			// channel must keep its device's pseudonym.
			dev, _, _ := strings.Cut(t, ":")
			r.anon.Add(dev)
			continue
		}
		if r.vocab[t] || numeric.MatchString(t) || len(t) < 3 {
			r.skipped = append(r.skipped, t)
			continue
		}
		r.anon.Add(t)
	}
	sort.Strings(r.skipped)
}

func readCred(path string) (user, pass string, err error) {
	f, err := os.Open(path) //nolint:gosec // a developer-supplied path
	if err != nil {
		return "", "", err
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		k, v, ok := strings.Cut(strings.TrimSpace(sc.Text()), "=")
		if !ok {
			continue
		}
		v = strings.Trim(v, `"'`)
		switch k {
		case "CCU_USER":
			user = v
		case "CCU_PASS":
			pass = v
		}
	}
	if user == "" || pass == "" {
		return "", "", errors.New("credential file lacks CCU_USER or CCU_PASS")
	}
	return user, pass, sc.Err()
}

// The one write of the write part: STATE of the switch channel the
// developer sanctioned for live tests, switched on and then, always,
// explicitly off. The callback part has its own, cuxdWrites.
const (
	writeAddress   = "00021BE9957782:4"
	writeParameter = "STATE"
)

// guardWrite stops any write other than the sanctioned one.
func guardWrite(method, address, parameter string, v value.Value) {
	if _, isBool := v.(value.Bool); method != "setValue" || address != writeAddress || parameter != writeParameter || !isBool {
		panic("hmrpc-capture: refusing write " + method + " " + address + " " + parameter)
	}
}

// writeSwitch records setValue on and off on the sanctioned channel. The
// final off is sent even when the on failed.
func (r *run) writeSwitch(url string) {
	c, err := xmlrpc.NewClient(url, xmlrpc.WithHTTPClient(&http.Client{Transport: &r.rec, Timeout: time.Minute}),
		xmlrpc.WithBasicAuth(r.user, r.pass), xmlrpc.WithInterface("HmIP-RF"))
	if err != nil {
		panic(err)
	}
	r.addWithChannel(writeAddress)
	read := func(name string) {
		r.guard("getValue")
		ctx, cancel := context.WithTimeout(r.ctx, callTimeout)
		_, err := c.Call(ctx, "getValue", value.String(writeAddress), value.String(writeParameter))
		cancel()
		r.keep(r.rec.take(), "xmlrpc", "HmIP-RF", name, "getValue", err)
	}
	set := func(name string, on bool) error {
		v := value.Bool(on)
		guardWrite("setValue", writeAddress, writeParameter, v)
		ctx, cancel := r.closing()
		_, err := c.Call(ctx, "setValue", value.String(writeAddress), value.String(writeParameter), v)
		cancel()
		r.keep(r.rec.take(), "xmlrpc", "HmIP-RF", name, "setValue", err)
		return err
	}
	read("write_getValue_before")
	if r.ctx.Err() != nil {
		return
	}
	_ = set("write_setValue_on", true)
	r.pause(3 * time.Second)
	read("write_getValue_on")
	if err := set("write_setValue_off", false); err != nil {
		fmt.Fprintln(os.Stderr, "WARNING: the final off failed; switch", writeAddress, "may be on:", errorClass(err))
		return
	}
	r.pause(3 * time.Second)
	read("write_getValue_off")
}

func (r *run) guard(method string) {
	if !readMethods[method] {
		panic("hmrpc-capture: " + method + " is not a read method")
	}
}

func (r *run) keep(e *Exchange, proto, target, name, method string, callErr error) {
	e.Protocol, e.Target, e.Name, e.Method = proto, target, name, method
	if callErr != nil {
		e.Error = errorClass(callErr)
		if os.Getenv("HMRPC_CAPTURE_DEBUG") != "" {
			fmt.Fprintf(os.Stderr, "  debug: %v\n", callErr)
		}
	}
	r.out = append(r.out, e)
	fmt.Fprintf(os.Stderr, "%-8s %-15s %-40s %7d bytes %s\n", proto, target, name, len(e.resp), e.Error)
}

// errorClass names the sentinel an error matches, never its text, which may
// carry identifying detail.
func errorClass(err error) string {
	if f, ok := errors.AsType[*hmrpc.Fault](err); ok {
		return fmt.Sprintf("fault %d", f.Code)
	}
	if je, ok := errors.AsType[*jsonrpc.Error](err); ok {
		return fmt.Sprintf("json-rpc error %d", je.Code)
	}
	for _, s := range []error{rega.ErrSyntax, rega.ErrAborted, hmrpc.ErrAuthFailure, hmrpc.ErrReplyLost, hmrpc.ErrNoConnection, hmrpc.ErrMalformed, hmrpc.ErrInternalBackendException, hmrpc.ErrClientException} {
		if errors.Is(err, s) {
			return s.Error()
		}
	}
	return "error"
}

func (r *run) xml(iface, url string) {
	c, err := xmlrpc.NewClient(url, xmlrpc.WithHTTPClient(&http.Client{Transport: &r.rec, Timeout: time.Minute}),
		xmlrpc.WithBasicAuth(r.user, r.pass), xmlrpc.WithInterface(iface), xmlrpc.WithResponseLimit(64<<20))
	if err != nil {
		panic(err)
	}
	call := func(name, method string, params ...value.Value) value.Value {
		r.guard(method)
		ctx, cancel := context.WithTimeout(r.ctx, callTimeout)
		v, err := c.Call(ctx, method, params...)
		cancel()
		r.keep(r.rec.take(), "xmlrpc", iface, name, method, err)
		r.collect(v)
		return v
	}
	call("system.listMethods", "system.listMethods")
	devs := call("listDevices", "listDevices")
	addr, ch := pick(devs)
	if addr == "" {
		return
	}
	call("getDeviceDescription", "getDeviceDescription", value.String(addr))
	call("getParamsetDescription_MASTER", "getParamsetDescription", value.String(addr), value.String("MASTER"))
	if ch != "" {
		call("getParamsetDescription_VALUES", "getParamsetDescription", value.String(ch), value.String("VALUES"))
		var p string
		for i, cand := range channels(devs, 12) {
			name := "getParamset_VALUES"
			if i > 0 {
				name = fmt.Sprintf("getParamset_VALUES_%d", i)
			}
			vals := call(name, "getParamset", value.String(cand), value.String("VALUES"))
			if p = firstKey(vals); p != "" {
				ch = cand
				break
			}
		}
		if p != "" {
			call("getValue", "getValue", value.String(ch), value.String(p))
			call("system.multicall_valid", "system.multicall", value.Array{
				getValueCall(value.String(ch), value.String(p)),
				getValueCall(value.String(ch), value.String(p)),
			})
			call("system.multicall", "system.multicall", value.Array{
				getValueCall(value.String(ch), value.String(p)),
				getValueCall(value.String("XXX0000000:1"), value.String(p)),
			})
		}
		call("getLinks", "getLinks", value.String(ch), value.Int(0))
	}
	call("fault_unknown_device", "getValue", value.String("XXX0000000:1"), value.String("STATE"))
	call("fault_unknown_paramset", "getParamset", value.String(addr), value.String("NO_SUCH_SET"))
	call("fault_unknown_method", "system.notAMethod")
	call("getServiceMessages", "getServiceMessages")
	call("getInstallMode", "getInstallMode")
	call("getVersion", "getVersion")
	if iface == "BidCoS-RF" {
		call("listBidcosInterfaces", "listBidcosInterfaces")
	}
}

// getValueCall is one getValue entry of a system.multicall batch.
func getValueCall(params ...value.Value) value.Value {
	return value.Struct{Members: []value.Member{
		{Name: "methodName", Value: value.String("getValue")},
		{Name: "params", Value: value.Array(params)},
	}}
}

// tappedBinClient returns a BIN-RPC client whose connection bytes tap
// records; tap.take returns the bytes of the last call.
func tappedBinClient(iface, addr string) (*binrpc.Client, *binTap) {
	tap := &binTap{}
	dial := func(ctx context.Context, network, a string) (net.Conn, error) {
		var d net.Dialer
		conn, err := d.DialContext(ctx, network, a)
		if err != nil {
			return nil, err
		}
		tap.mu.Lock()
		tap.wr.Reset()
		tap.rd.Reset()
		tap.mu.Unlock()
		return tapConn{Conn: conn, rec: tap}, nil
	}
	c, err := binrpc.NewClient(addr, binrpc.WithDialer(dial), binrpc.WithInterface(iface), binrpc.WithResponseLimit(64<<20))
	if err != nil {
		panic(err)
	}
	return c, tap
}

// take returns the bytes recorded since the last take.
func (t *binTap) take() *Exchange {
	t.mu.Lock()
	defer t.mu.Unlock()
	e := &Exchange{req: bytes.Clone(t.wr.Bytes()), resp: bytes.Clone(t.rd.Bytes())}
	t.wr.Reset()
	t.rd.Reset()
	return e
}

func (r *run) bin(iface, addr string) {
	c, tap := tappedBinClient(iface, addr)
	call := func(name, method string, params ...value.Value) value.Value {
		r.guard(method)
		ctx, cancel := context.WithTimeout(r.ctx, callTimeout)
		v, err := c.Call(ctx, method, params...)
		cancel()
		r.keep(tap.take(), "binrpc", iface, name, method, err)
		r.collect(v)
		return v
	}
	call("system.listMethods", "system.listMethods")
	devs := call("listDevices", "listDevices")
	addr0, ch := pick(devs)
	if addr0 == "" {
		return
	}
	call("getDeviceDescription", "getDeviceDescription", value.String(addr0))
	if ch != "" {
		call("getParamsetDescription_VALUES", "getParamsetDescription", value.String(ch), value.String("VALUES"))
		vals := call("getParamset_VALUES", "getParamset", value.String(ch), value.String("VALUES"))
		if p := firstKey(vals); p != "" {
			call("system.multicall", "system.multicall", value.Array{
				getValueCall(value.String(ch), value.String(p)),
				getValueCall(value.String("XXX0000000:1"), value.String(p)),
			})
		}
	}
	call("fault_unknown_device", "getValue", value.String("XXX0000000:1"), value.String("STATE"))
}

func (r *run) json(endpoint string) {
	c, err := jsonrpc.NewClient(endpoint, jsonrpc.WithHTTPClient(&http.Client{Transport: &r.rec, Timeout: time.Minute}),
		jsonrpc.WithCredentials(r.user, r.pass), jsonrpc.WithResponseLimit(128<<20))
	if err != nil {
		panic(err)
	}
	call := func(name, method string, params jsonrpc.Params) {
		r.guard(method)
		var out any
		ctx, cancel := context.WithTimeout(r.ctx, callTimeout)
		err := c.Call(ctx, method, params, &out)
		cancel()
		r.keep(r.rec.take(), "jsonrpc", "api", name, method, err)
		r.collectJSON("", out)
		// A session the CCU dropped during the run was replaced by a new one.
		r.anon.Add(c.SessionID())
	}
	// The first call logs in; record the login exchange on its own.
	r.guard("Session.login")
	if err := c.EnsureSession(r.ctx); err != nil {
		r.keep(r.rec.take(), "jsonrpc", "api", "Session.login", "Session.login", err)
		return
	}
	login := r.rec.take()
	r.keep(login, "jsonrpc", "api", "Session.login", "Session.login", nil)
	r.anon.Add(c.SessionID())
	call("Interface.listInterfaces", "Interface.listInterfaces", nil)
	call("Interface.isPresent", "Interface.isPresent", jsonrpc.Params{"interface": "HmIP-RF"})
	call("Room.getAll", "Room.getAll", nil)
	call("Subsection.getAll", "Subsection.getAll", nil)
	call("Program.getAll", "Program.getAll", nil)
	call("SysVar.getAll", "SysVar.getAll", nil)
	call("Device.listAllDetail", "Device.listAllDetail", nil)
	call("CCU.getVersion", "CCU.getVersion", nil)
	call("ReGa.runScript", "ReGa.runScript", jsonrpc.Params{"script": readScript})
	call("error_method_not_found", "system.notAMethod", nil)
	call("error_missing_argument", "Interface.getValue", jsonrpc.Params{"interface": "HmIP-RF"})
	r.guard("Session.logout")
	ctx, cancel := r.closing()
	err = c.Logout(ctx)
	cancel()
	r.keep(r.rec.take(), "jsonrpc", "api", "Session.logout", "Session.logout", err)
}

// pick returns the first device address and its first channel from a
// listDevices answer.
func pick(devs value.Value) (dev, ch string) {
	arr, _ := value.AsArray(devs)
	for _, d := range arr {
		a, err := value.Field[value.String](d, "ADDRESS")
		if err != nil {
			continue
		}
		if !strings.Contains(string(a), ":") && dev == "" {
			dev = string(a)
		}
		if strings.HasSuffix(string(a), ":1") && ch == "" {
			ch = string(a)
		}
	}
	return dev, ch
}

// channels returns up to n channel addresses from a listDevices answer,
// the first channel other than :0 of each device.
func channels(devs value.Value, n int) []string {
	var out []string
	seen := map[string]bool{}
	arr, _ := value.AsArray(devs)
	for _, d := range arr {
		a, err := value.Field[value.String](d, "ADDRESS")
		if err != nil || !strings.Contains(string(a), ":") || strings.HasSuffix(string(a), ":0") {
			continue
		}
		dev, _, _ := strings.Cut(string(a), ":")
		if seen[dev] {
			continue
		}
		seen[dev] = true
		out = append(out, string(a))
		if len(out) == n {
			break
		}
	}
	return out
}

func firstKey(v value.Value) string {
	s, err := value.AsStruct(v)
	if err != nil || len(s.Members) == 0 {
		return ""
	}
	return s.Members[0].Name
}

// ipv4 matches a bare IPv4 address.
var ipv4 = regexp.MustCompile(`^(\d{1,3}\.){3}\d{1,3}$`)

// serial matches device and channel addresses: 10 to 14 letters or digits,
// optionally a channel suffix. Callers also require a digit.
var serial = regexp.MustCompile(`^[A-Za-z0-9]{10,14}(:\d+)?$`)

// identifyingMembers are the struct members whose string values name a
// device, a person's room, or anything else not to publish.
var identifyingMembers = map[string]bool{
	"ADDRESS": true, "PARENT": true, "CHILDREN": true, "INTERFACE_ADDRESS": true,
	"name": true, "description": true, "value": true, "valueList": true,
	"valueName0": true, "valueName1": true, "address": true, "info": true,
	"username": true, "password": true, "sender": true, "receiver": true,
	"SENDER": true, "RECEIVER": true, "DESCRIPTION": true, "NAME": true,
	"hostname": true, "user": true, "ntp_servers": true, "ntp_servers_active": true,
}

// treeMembers are the members that hold the nodes of an openccu-lite enum tree
// (occulited.Enum, occulited.Node). The id of a node is made from its name, a room
// for one; elsewhere an id is a number or a protocol word.
var treeMembers = map[string]bool{"tree": true, "children": true}

// noteKept records that a string of the named member stays as it is.
func (r *run) noteKept(member string) {
	if member == "" {
		return
	}
	if r.unlisted == nil {
		r.unlisted = map[string]bool{}
	}
	r.unlisted[member] = true
}

func (r *run) collect(v value.Value) { r.walk("", v) }

func (r *run) walk(member string, v value.Value) {
	switch x := v.(type) {
	case value.String:
		s := string(x)
		if identifyingMembers[member] || (serial.MatchString(s) && strings.ContainsAny(s, "0123456789")) {
			r.addWithChannel(s)
		} else {
			r.noteKept(member)
		}
	case value.Struct:
		for _, m := range x.Members {
			r.vocab[m.Name] = true
			r.walk(m.Name, m.Value)
		}
	case value.Array:
		for _, e := range x {
			r.walk(member, e)
		}
	}
}

// addWithChannel records s; for a channel address it records only the
// device part, so the device and its channels share one pseudonym and the
// channel number stays.
func (r *run) addWithChannel(s string) {
	if dev, _, ok := strings.Cut(s, ":"); ok && serial.MatchString(dev) {
		r.pending[dev] = true
		return
	}
	r.pending[s] = true
}

func (r *run) collectJSON(key string, v any) {
	switch x := v.(type) {
	case string:
		if identifyingMembers[key] || ipv4.MatchString(x) || (serial.MatchString(x) && strings.ContainsAny(x, "0123456789")) {
			r.addWithChannel(x)
		} else {
			r.noteKept(key)
		}
	case map[string]any:
		for k, e := range x {
			r.vocab[k] = true
			if id, ok := e.(string); ok && k == "id" && treeMembers[key] {
				r.pending[id] = true
				continue
			}
			r.collectJSON(k, e)
		}
	case []any:
		for _, e := range x {
			r.collectJSON(key, e)
		}
	}
}

// write pseudonymises every exchange, proves no original survived, neither in
// the bytes nor in the strings a reader decodes from them, and only then
// writes the fixtures and their index.
func (r *run) write(dir string) error {
	for _, e := range r.out {
		for _, body := range []*[]byte{&e.req, &e.resp} {
			clean, err := pseudonymise(r.anon, *body)
			if err != nil {
				return fmt.Errorf("%s/%s/%s: %w; nothing written", e.Protocol, e.Target, e.Name, err)
			}
			*body = clean
		}
		if !utf8.Valid(e.resp) && e.Protocol == "jsonrpc" {
			fmt.Fprintf(os.Stderr, "note: %s answered ISO-8859-1 (%d bytes)\n", e.Name, len(e.resp))
		}
	}
	for _, e := range r.out {
		base := filepath.Join(e.Protocol, sanitize(e.Target), sanitize(e.Name))
		var err error
		if e.Request, err = writeBlob(dir, base+".request", e.req); err != nil {
			return err
		}
		if e.Response, err = writeBlob(dir, base+".response", e.resp); err != nil {
			return err
		}
	}
	sort.Slice(r.out, func(i, j int) bool { return r.out[i].Request < r.out[j].Request })
	idx, err := json.MarshalIndent(r.out, "", "  ")
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "pseudonymised %d identifying strings in %d exchanges; kept %d short or structural ones\n", r.anon.Len(), len(r.out), len(r.skipped))
	if len(r.unlisted) > 0 {
		fmt.Fprintf(os.Stderr, "review: strings of these members were kept unless they looked like an address: %s\n",
			strings.Join(slices.Sorted(maps.Keys(r.unlisted)), ", "))
	}
	if os.Getenv("HMRPC_CAPTURE_SHOW_KEPT") != "" {
		fmt.Fprintf(os.Stderr, "kept: %q\n", r.skipped)
	}
	return os.WriteFile(filepath.Join(dir, "index.json"), append(idx, '\n'), 0o600)
}

// pseudonymise replaces every original of m in body and reports a body that
// still holds one. The error names no original.
func pseudonymise(m *anon.Mapper, body []byte) ([]byte, error) {
	out := m.Apply(body)
	if leaks := m.Leaks(out); len(leaks) > 0 {
		return nil, fmt.Errorf("%d identifying strings survived", len(leaks))
	}
	text, ok := decodedStrings(out)
	if !ok {
		if _, before := decodedStrings(body); before {
			return nil, errors.New("the replacement broke the document")
		}
		// Neither JSON nor XML, such as a BIN-RPC frame or a script: no
		// escapes to decode, the bytes are the strings.
		return out, nil
	}
	if leaks := m.Leaks(text); len(leaks) > 0 {
		return nil, fmt.Errorf("%d identifying strings survived in the decoded document", len(leaks))
	}
	return out, nil
}

// decodedStrings returns every string a reader gets from a JSON or XML body,
// each on a line of its own: JSON keys and string values, XML text and
// attribute values. A body that is not UTF-8 is read as ISO-8859-1. Text before
// the XML of a ReGa answer counts as XML text. ok is false for a body that is
// neither.
func decodedStrings(body []byte) (text []byte, ok bool) {
	if !utf8.Valid(body) {
		body = latin1.DecodeBytes(body)
	}
	var out bytes.Buffer
	add := func(s string) { out.WriteString(s); out.WriteByte('\n') }
	var doc any // any JSON document
	if json.Unmarshal(body, &doc) == nil {
		addJSON(doc, add)
		return out.Bytes(), true
	}
	if !bytes.ContainsRune(body, '<') {
		return nil, false
	}
	dec := xml.NewDecoder(bytes.NewReader(body))
	// The bytes are UTF-8 by now, whatever the declaration says.
	dec.CharsetReader = func(_ string, in io.Reader) (io.Reader, error) { return in, nil }
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return out.Bytes(), true
		}
		if err != nil {
			return nil, false
		}
		switch x := tok.(type) {
		case xml.CharData:
			add(string(x))
		case xml.StartElement:
			for _, a := range x.Attr {
				add(a.Value)
			}
		}
	}
}

// addJSON calls add for every key and string of a decoded JSON document.
func addJSON(v any, add func(string)) {
	switch x := v.(type) {
	case string:
		add(x)
	case []any:
		for _, e := range x {
			addJSON(e, add)
		}
	case map[string]any:
		for k, e := range x {
			add(k)
			addJSON(e, add)
		}
	}
}

func sanitize(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '/' || r == ' ' || r == ':' {
			return '_'
		}
		return r
	}, s)
}

// writeBlob writes b under name, gzip-compressed above 64 KiB, and returns
// the path relative to dir.
func writeBlob(dir, name string, b []byte) (string, error) {
	if len(b) > 64<<10 {
		name += ".gz"
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		zw.ModTime = time.Time{}
		if _, err := zw.Write(b); err != nil {
			return "", err
		}
		if err := zw.Close(); err != nil {
			return "", err
		}
		b = buf.Bytes()
	}
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return "", err
	}
	return filepath.ToSlash(name), os.WriteFile(path, b, 0o600)
}
