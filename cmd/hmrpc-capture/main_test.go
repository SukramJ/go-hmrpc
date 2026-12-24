// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/internal/anon"
	"sukramj.dev/go-hmrpc/jsonrpc"
	"sukramj.dev/go-hmrpc/value"
)

func newRun() *run {
	return &run{anon: anon.New([]byte("k")), stats: map[string]int{}, vocab: map[string]bool{}, pending: map[string]bool{}}
}

// TestReadMethodsHoldNoWrite keeps the allowlist free of anything that
// changes state on the CCU: the tool runs against a live installation.
func TestReadMethodsHoldNoWrite(t *testing.T) {
	writePrefixes := []string{"set", "put", "init", "add", "delete", "remove", "report", "install", "change", "activate", "update", "restore", "clear", "abort", "determine", "rssi", "ping", "logLevel"}
	for m := range readMethods {
		name := m[strings.LastIndex(m, ".")+1:]
		for _, p := range writePrefixes {
			if strings.HasPrefix(strings.ToLower(name), strings.ToLower(p)) {
				t.Errorf("%s looks like a write", m)
			}
		}
	}
}

func TestGuardStopsAMethodOutsideTheAllowlist(t *testing.T) {
	r := newRun()
	r.guard("getValue")
	defer func() {
		if recover() == nil {
			t.Fatal("setValue passed the guard")
		}
	}()
	r.guard("setValue")
}

func TestCollectAndFlushReplaceIdentifyingStrings(t *testing.T) {
	r := newRun()
	r.vocab["STATE"] = true
	r.collect(value.Array{value.Struct{Members: []value.Member{
		{Name: "ADDRESS", Value: value.String("ABC1234567:1")},
		{Name: "NAME", Value: value.String("Küche Licht")},
		{Name: "TYPE", Value: value.String("HMIP-PS")},
		{Name: "value", Value: value.String("12.5")},
		{Name: "info", Value: value.String("ok")},
		{Name: "description", Value: value.String("STATE")},
	}}})
	var js any
	_ = json.Unmarshal([]byte(`{"address":"XYZ9876543210","name":"Bad","list":["0001234567"]}`), &js)
	r.collectJSON("", js)
	r.flush()
	raw := []byte("ABC1234567:1 ABC1234567 Küche Licht XYZ9876543210 0001234567 Bad HMIP-PS 12.5 ok STATE")
	out := string(r.anon.Apply(raw))
	for _, gone := range []string{"ABC1234567", "Küche Licht", "XYZ9876543210", "0001234567", "Bad"} {
		if strings.Contains(out, gone) {
			t.Errorf("%q survived: %s", gone, out)
		}
	}
	for _, kept := range []string{"HMIP-PS", "12.5", "ok", "STATE"} {
		if !strings.Contains(out, kept) {
			t.Errorf("%q was replaced: %s", kept, out)
		}
	}
	if len(r.skipped) != 3 {
		t.Errorf("skipped = %q", r.skipped)
	}
}

func TestWriteStoresBlobsAndIndex(t *testing.T) {
	dir := t.TempDir()
	r := newRun()
	r.anon.Add("Secret Room")
	large := bytes.Repeat([]byte("x"), 70<<10)
	r.out = []*Exchange{
		{Name: "a/b", Protocol: "xmlrpc", Target: "HmIP-RF", Method: "m", req: []byte("Secret Room"), resp: []byte("<ok/>")},
		{Name: "big", Protocol: "jsonrpc", Target: "api", Method: "n", req: []byte("{}"), resp: append(large, 0xE4)},
	}
	if err := r.write(dir); err != nil {
		t.Fatal(err)
	}
	req, err := os.ReadFile(filepath.Join(dir, "xmlrpc", "HmIP-RF", "a_b.request"))
	if err != nil || strings.Contains(string(req), "Secret") || len(req) != len("Secret Room") {
		t.Fatalf("request %q, %v", req, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "jsonrpc", "api", "big.response.gz")); err != nil {
		t.Fatal(err)
	}
	var idx []Exchange
	raw, _ := os.ReadFile(filepath.Join(dir, "index.json"))
	if err := json.Unmarshal(raw, &idx); err != nil || len(idx) != 2 {
		t.Fatalf("index %s, %v", raw, err)
	}
}

func TestWriteRefusesWhenAnOriginalSurvives(t *testing.T) {
	dir := t.TempDir()
	r := newRun()
	// A replacement that contains its original leaves it in the bytes.
	r.anon.AddFixed("abc", "xabcx")
	r.out = []*Exchange{{Name: "n", Protocol: "xmlrpc", Target: "t", req: []byte("abc")}}
	if err := r.write(dir); err == nil || !strings.Contains(err.Error(), "nothing written") {
		t.Fatalf("err = %v", err)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("wrote %d entries despite a leak", len(entries))
	}
}

func TestReadCred(t *testing.T) {
	p := filepath.Join(t.TempDir(), "cred")
	_ = os.WriteFile(p, []byte("# comment\nCCU_USER=\"u\"\nCCU_PASS='p'\n"), 0o600)
	if u, pw, err := readCred(p); err != nil || u != "u" || pw != "p" {
		t.Fatalf("%q %q %v", u, pw, err)
	}
	_ = os.WriteFile(p, []byte("CCU_USER=u\n"), 0o600)
	if _, _, err := readCred(p); err == nil {
		t.Fatal("missing password accepted")
	}
	if _, _, err := readCred(filepath.Join(t.TempDir(), "none")); err == nil {
		t.Fatal("missing file accepted")
	}
}

func TestErrorClassNamesTheSentinelOnly(t *testing.T) {
	for want, err := range map[string]error{
		"fault -2":                 &hmrpc.Fault{Code: -2, Message: "Bücherregal"},
		"json-rpc error 401":       &jsonrpc.Error{Code: 401, Message: "x"},
		hmrpc.ErrReplyLost.Error(): errors.Join(hmrpc.ErrReplyLost, errors.New("10.0.0.1")),
		"error":                    errors.New("host 10.0.0.1"),
	} {
		if got := errorClass(err); got != want {
			t.Errorf("errorClass(%v) = %q, want %q", err, got, want)
		}
	}
}

func TestDeviceListHelpers(t *testing.T) {
	d := func(a string) value.Value {
		return value.Struct{Members: []value.Member{{Name: "ADDRESS", Value: value.String(a)}}}
	}
	devs := value.Array{d("DEV0000001"), d("DEV0000001:0"), d("DEV0000001:1"), d("DEV0000001:2"), d("DEV0000002:1"), value.Struct{}}
	if dev, ch := pick(devs); dev != "DEV0000001" || ch != "DEV0000001:1" {
		t.Fatalf("pick = %s %s", dev, ch)
	}
	if got := channels(devs, 5); strings.Join(got, ",") != "DEV0000001:1,DEV0000002:1" {
		t.Fatalf("channels = %v", got)
	}
	if got := channels(devs, 1); len(got) != 1 {
		t.Fatalf("channels limit = %v", got)
	}
	if firstKey(d("x")) != "ADDRESS" || firstKey(value.Struct{}) != "" || firstKey(value.Int(1)) != "" {
		t.Fatal("firstKey")
	}
	if sanitize("a/b c:d") != "a_b_c_d" {
		t.Fatal("sanitize")
	}
}

func TestGuardWriteAllowsOnlyTheSanctionedSwitch(t *testing.T) {
	guardWrite("setValue", writeAddress, writeParameter, value.Bool(false))
	for name, call := range map[string]func(){
		"other address":   func() { guardWrite("setValue", "00021BE9957782:3", writeParameter, value.Bool(true)) },
		"other parameter": func() { guardWrite("setValue", writeAddress, "LEVEL", value.Bool(true)) },
		"other method":    func() { guardWrite("putParamset", writeAddress, writeParameter, value.Bool(true)) },
		"non-bool value":  func() { guardWrite("setValue", writeAddress, writeParameter, value.Int(1)) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s passed the write guard", name)
				}
			}()
			call()
		}()
	}
}

func TestLiteProxyForwardsOnlyReads(t *testing.T) {
	read := []byte(`<?xml version="1.0"?><methodCall><methodName>listDevices</methodName><params/></methodCall>`)
	write := []byte(`<?xml version="1.0"?><methodCall><methodName>setValue</methodName><params/></methodCall>`)
	for _, c := range []struct {
		method, path string
		body         []byte
		want         bool
	}{
		{"GET", "/api/system/v1/status", nil, true},
		{"GET", "/api/system/v1/backup", nil, false},
		{"GET", "/api/rpc/v1/events", nil, false},
		{"GET", "/api/meta/v1/events/sse", nil, false},
		{"POST", "/api/rpc/v1/paramsets/HmIP-RF", []byte(`{}`), true},
		{"POST", "/api/rpc/v1/xmlrpc/HmIP-RF", read, true},
		{"POST", "/api/rpc/v1/xmlrpc/HmIP-RF", write, false},
		{"POST", "/api/rpc/v1/xmlrpc/HmIP-RF", []byte("junk"), false},
		{"POST", "/api/system/v1/reboot", nil, false},
		{"PUT", "/api/meta/v1/objects/x", nil, false},
		{"DELETE", "/api/system/v1/groups/1", nil, false},
	} {
		if got := liteAllowed(c.method, c.path, c.body); got != c.want {
			t.Errorf("%s %s = %v, want %v", c.method, c.path, got, c.want)
		}
	}
}

func TestReadToken(t *testing.T) {
	p := filepath.Join(t.TempDir(), "tok")
	_ = os.WriteFile(p, []byte("abc_123\n"), 0o600)
	if tok, err := readToken(p); err != nil || tok != "abc_123" {
		t.Fatalf("%q %v", tok, err)
	}
	for _, bad := range []string{"", "a b", "K=v"} {
		_ = os.WriteFile(p, []byte(bad), 0o600)
		if _, err := readToken(p); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	if _, err := readToken(filepath.Join(t.TempDir(), "none")); err == nil {
		t.Fatal("missing file accepted")
	}
}

func TestCATransportTrustsOnlyTheNamedCertificate(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	defer srv.Close()
	dir := t.TempDir()
	pemFile := func(name string, c *x509.Certificate) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Raw}), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	get := func(rt http.RoundTripper) error {
		resp, err := (&http.Client{Transport: rt}).Get(srv.URL)
		if err == nil {
			_ = resp.Body.Close()
		}
		return err
	}
	good, err := caTransport(pemFile("good.pem", srv.Certificate()))
	if err != nil {
		t.Fatal(err)
	}
	if err := get(good); err != nil {
		t.Fatalf("named certificate refused: %v", err)
	}
	bad, err := caTransport(pemFile("bad.pem", selfSigned(t)))
	if err != nil {
		t.Fatal(err)
	}
	if err := get(bad); err == nil {
		t.Fatal("a certificate other than the named one was accepted")
	}
	if err := get(transport); err == nil {
		t.Fatal("the default transport spoke HTTPS without -ca")
	}
	if _, err := caTransport(filepath.Join(dir, "none.pem")); err == nil {
		t.Error("missing file accepted")
	}
	empty := filepath.Join(dir, "empty.pem")
	_ = os.WriteFile(empty, []byte("no pem"), 0o600)
	if _, err := caTransport(empty); err == nil {
		t.Error("file without a certificate accepted")
	}
}

// selfSigned returns a CA certificate for 127.0.0.1 that is not the one
// every httptest server shares.
func selfSigned(t *testing.T) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestChannelAddressesKeepTheirDeviceAndNumber(t *testing.T) {
	r := newRun()
	r.collect(value.Array{
		value.Struct{Members: []value.Member{{Name: "ADDRESS", Value: value.String("ABC1234567")}}},
		value.Struct{Members: []value.Member{{Name: "ADDRESS", Value: value.String("ABC1234567:1")}, {Name: "PARENT", Value: value.String("ABC1234567")}}},
	})
	r.pending["XYZ7654321:12"] = true
	r.flush()
	out := string(r.anon.Apply([]byte("ABC1234567 ABC1234567:1 XYZ7654321:12")))
	f := strings.Fields(out)
	if f[1] != f[0]+":1" {
		t.Fatalf("channel %q does not extend device %q", f[1], f[0])
	}
	if !strings.HasSuffix(f[2], ":12") || strings.Contains(out, "ABC1234567") || strings.Contains(out, "XYZ7654321") {
		t.Fatalf("out = %s", out)
	}
}

func TestCallbackEventsKeepCentralAndHideForeignClients(t *testing.T) {
	r := newRun()
	h := &cbRecorder{r: r}
	ctx := context.Background()
	_ = h.Event(ctx, "hmrpc-capture-HmIP-RF", "CENTRAL:0", "PONG", value.String("loom-Somewhere-HmIP-RF#33"))
	_ = h.Event(ctx, "hmrpc-capture-HmIP-RF", "CENTRAL", "PONG", value.String("hmrpc-capture-HmIP-RF"))
	_ = h.Event(ctx, "hmrpc-capture-HmIP-RF", "ABC1234567:3", "STATE", value.Bool(true))
	r.flush()
	out := string(r.anon.Apply([]byte("CENTRAL:0 CENTRAL loom-Somewhere-HmIP-RF#33 hmrpc-capture-HmIP-RF ABC1234567:3")))
	f := strings.Fields(out)
	if f[0] != "CENTRAL:0" || f[1] != "CENTRAL" || f[3] != "hmrpc-capture-HmIP-RF" {
		t.Fatalf("protocol words changed: %s", out)
	}
	if strings.Contains(out, "Somewhere") || strings.Contains(out, "ABC1234567") || !strings.HasSuffix(f[4], ":3") {
		t.Fatalf("identifying strings survived: %s", out)
	}
}

func TestSplitFramesPairsBinRPCMessages(t *testing.T) {
	var req, resp bytes.Buffer
	_ = binrpc.WriteRequest(&req, "event", []value.Value{value.String("id")})
	_ = binrpc.WriteRequest(&req, "listDevices", []value.Value{value.String("id")})
	_ = binrpc.WriteResponse(&resp, value.String(""))
	f := splitFrames(append(req.Bytes(), 'B', 'i'))
	if len(f) != 3 || binMethod(f[0]) != "event" || binMethod(f[1]) != "listDevices" || binMethod(f[2]) != "not_binrpc" {
		t.Fatalf("frames %q", f)
	}
	if got := splitFrames(resp.Bytes()); len(got) != 1 || !bytes.Equal(got[0], resp.Bytes()) {
		t.Fatalf("response frames %q", got)
	}
	if binMethod([]byte("POST / H")) != "not_binrpc" || binMethod([]byte("Bin\x00\x00\x00\x00\x09")) != "unknown" {
		t.Fatal("non-requests not labelled")
	}
}

func TestLimitPerMethodKeepsTheFirstOfEach(t *testing.T) {
	in := make([]*Exchange, 0, perMethodLimit+3)
	for range perMethodLimit + 2 {
		in = append(in, &Exchange{Method: "event"})
	}
	in = append(in, &Exchange{Method: "newDevices"})
	out := limitPerMethod("", in)
	if len(out) != perMethodLimit+1 || out[0].Name != "event" || out[1].Name != "event_2" || out[len(out)-1].Name != "newDevices" {
		names := make([]string, len(out))
		for i, e := range out {
			names[i] = e.Name
		}
		t.Fatalf("names %v", names)
	}
}

func TestCUxDWritesAreGuardedAndEndOff(t *testing.T) {
	last := map[string]value.Value{}
	for _, w := range cuxdWrites {
		guardCUxDWrite(w)
		last[w.address+" "+w.parameter] = w.v
	}
	for k, v := range last {
		if v != value.Bool(false) && v != value.Double(0) {
			t.Errorf("%s is left at %v", k, v)
		}
	}
	defer func() {
		if recover() == nil {
			t.Fatal("a write to an unsanctioned channel was not refused")
		}
	}()
	guardCUxDWrite(cuxdWrite{address: "CUX2800001:1", parameter: "STATE", v: value.Bool(true)})
}
