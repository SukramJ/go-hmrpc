// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/occulited"
)

// recorder answers every request with status/body and records it.
func recorder(t *testing.T, status int, body string, hdr map[string]string) (srv *httptest.Server, requests func() []seen) {
	t.Helper()
	var mu sync.Mutex
	var got []seen
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		got = append(got, seen{method: r.Method, auth: r.Header.Get("Authorization"), length: r.Header.Get("Content-Length"), body: string(b)})
		mu.Unlock()
		for k, v := range hdr {
			w.Header().Set(k, v)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv, func() []seen {
		mu.Lock()
		defer mu.Unlock()
		return append([]seen(nil), got...)
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	t.Parallel()
	for _, cfg := range []occulited.Config{
		{},
		{BaseURL: "ftp://box"},
		{BaseURL: "http://"},
		{BaseURL: "https://box", TLSFingerprint: "abcd"},
		// A pin is checked in the TLS handshake, and here there is none.
		{BaseURL: "http://box", TLSFingerprint: strings.Repeat("ab", 32)},
		{BaseURL: "http://box/%zz"},
	} {
		if _, err := occulited.New(cfg); err == nil {
			t.Errorf("New(%+v) accepted", cfg)
		}
	}
}

func TestXMLRPCURLEscapesTheInterface(t *testing.T) {
	t.Parallel()
	c := newClient(t, "https://box.local/", "")
	if got, want := c.XMLRPCURL("HmIP-RF"), "https://box.local/api/rpc/v1/xmlrpc/HmIP-RF"; got != want {
		t.Errorf("XMLRPCURL %q, want %q", got, want)
	}
	if got := c.XMLRPCURL("a b"); !strings.HasSuffix(got, "/a%20b") {
		t.Errorf("XMLRPCURL %q not escaped", got)
	}
	if c.BaseURL() != "https://box.local" {
		t.Errorf("BaseURL %q", c.BaseURL())
	}
}

// TestTransportSendsBearerAndBodyRule pins the request rules: the bearer
// credential, and "{}" with a Content-Length on every body method that
// has nothing to send, while GET stays bodiless.
func TestTransportSendsBearerAndBodyRule(t *testing.T) {
	t.Parallel()
	srv, got := recorder(t, http.StatusOK, "{}", nil)
	c := newClient(t, srv.URL, "olt_secret")
	hc := c.HTTPClient()
	ctx := context.Background()
	for _, m := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		req, _ := http.NewRequestWithContext(ctx, m, srv.URL+"/api/x", http.NoBody)
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", m, err)
		}
		_ = resp.Body.Close()
	}
	// A body of unknown length is buffered to get a length.
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/api/x", io.MultiReader(strings.NewReader(`{"a":1}`)))
	req.ContentLength = -1
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("streamed POST: %v", err)
	}
	_ = resp.Body.Close()
	// An empty body of unknown length becomes "{}".
	req, _ = http.NewRequestWithContext(ctx, http.MethodPut, srv.URL+"/api/x", io.MultiReader(strings.NewReader("")))
	req.ContentLength = -1
	resp, err = hc.Do(req)
	if err != nil {
		t.Fatalf("empty streamed PUT: %v", err)
	}
	_ = resp.Body.Close()

	rows := got()
	if len(rows) != 7 {
		t.Fatalf("%d requests", len(rows))
	}
	for _, r := range rows {
		if r.auth != "Bearer olt_secret" {
			t.Errorf("%s auth %q", r.method, r.auth)
		}
	}
	if rows[0].body != "" || rows[0].length != "" {
		t.Errorf("GET carried a body %q (length %q)", rows[0].body, rows[0].length)
	}
	for _, r := range rows[1:5] {
		if r.body != "{}" || r.length != "2" {
			t.Errorf("%s body %q length %q, want {} / 2", r.method, r.body, r.length)
		}
	}
	if rows[5].body != `{"a":1}` || rows[5].length != "7" {
		t.Errorf("streamed POST body %q length %q", rows[5].body, rows[5].length)
	}
	if rows[6].body != "{}" || rows[6].length != "2" {
		t.Errorf("empty streamed PUT body %q length %q", rows[6].body, rows[6].length)
	}
}

// failingReader fails the body read the transport does to buffer it.
type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("disk gone") }

func TestTransportReportsAnUnreadableBody(t *testing.T) {
	t.Parallel()
	srv, got := recorder(t, http.StatusOK, "{}", nil)
	c := newClient(t, srv.URL, "")
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL, io.MultiReader(failingReader{}))
	req.ContentLength = -1
	resp, err := c.HTTPClient().Do(req)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("an unreadable body was sent")
	}
	if !strings.Contains(err.Error(), "buffer request body") || len(got()) != 0 {
		t.Errorf("err %v, %d requests", err, len(got()))
	}
}

func TestTransportWithoutTokenSendsNoCredential(t *testing.T) {
	t.Parallel()
	srv, got := recorder(t, http.StatusOK, "{}", nil)
	c := newClient(t, srv.URL, "")
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, http.NoBody)
	resp, err := c.HTTPClient().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if a := got()[0].auth; a != "" {
		t.Errorf("auth %q, want none", a)
	}
}

// TestTransportKeepsAnAuthorizationOfTheCaller: a request that names its
// own credential keeps it; the client's token does not replace it.
func TestTransportKeepsAnAuthorizationOfTheCaller(t *testing.T) {
	t.Parallel()
	srv, got := recorder(t, http.StatusOK, "{}", nil)
	c := newClient(t, srv.URL, "olt_own")
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, http.NoBody)
	req.Header.Set("Authorization", "Bearer other")
	resp, err := c.HTTPClient().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if a := got()[0].auth; a != "Bearer other" {
		t.Errorf("auth %q, want the caller's", a)
	}
}

// TestTransportClassifiesRefusals pins the answer rules: 503 down and
// starting are connection failures, 401 an auth failure, 403 with a
// scope a missing scope; everything else passes through.
func TestTransportClassifiesRefusals(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		status int
		body   string
		check  func(t *testing.T, err error)
	}{
		{"down", 503, `{"error":"down","message":"x"}`, func(t *testing.T, err error) {
			t.Helper()
			if !errors.Is(err, hmrpc.ErrNoConnection) {
				t.Errorf("%v not ErrNoConnection", err)
			}
		}},
		{"starting", 503, `{"error":"starting","message":"x"}`, func(t *testing.T, err error) {
			t.Helper()
			var apiErr *occulited.APIError
			if !errors.Is(err, hmrpc.ErrNoConnection) || !errors.As(err, &apiErr) || apiErr.RetryAfter.Seconds() != 5 {
				t.Errorf("%v: not a starting refusal with Retry-After 5", err)
			}
		}},
		{"unauthenticated", 401, `{"error":"unauthenticated","message":"login required"}`, func(t *testing.T, err error) {
			t.Helper()
			if !errors.Is(err, hmrpc.ErrAuthFailure) || errors.Is(err, hmrpc.ErrNoConnection) {
				t.Errorf("%v not a pure auth failure", err)
			}
		}},
		{"scope", 403, `{"error":"forbidden","message":"the scope power is required","scope":"power"}`, func(t *testing.T, err error) {
			t.Helper()
			var sm *occulited.ScopeMissingError
			if !errors.As(err, &sm) || sm.Scope != "power" || !errors.Is(err, occulited.ErrScopeMissing) ||
				!errors.Is(err, hmrpc.ErrPermissionDenied) {
				t.Errorf("%v not ScopeMissing(power)", err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv, _ := recorder(t, tc.status, tc.body, map[string]string{"Retry-After": "5", "Content-Type": "application/json"})
			c := newClient(t, srv.URL, "t")
			req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, http.NoBody)
			resp, err := c.HTTPClient().Do(req)
			if err == nil {
				_ = resp.Body.Close()
				t.Fatal("no error")
			}
			tc.check(t, err)
		})
	}
}

// TestRetryAfterDoesNotWrap: a number of seconds beyond a [time.Duration] is the
// longest one, not a short or a negative one.
func TestRetryAfterDoesNotWrap(t *testing.T) {
	t.Parallel()
	for value, want := range map[string]time.Duration{
		"30": 30 * time.Second, "-1": 0, "soon": 0,
		"18446744074": math.MaxInt64 / time.Second * time.Second, "9223372036854775807": math.MaxInt64 / time.Second * time.Second,
	} {
		b := newBox(t, map[string]http.HandlerFunc{"GET /api/system/v1/health": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", value)
			writeJSON(w, http.StatusServiceUnavailable, `{"error":"starting"}`)
		}})
		_, err := newClient(t, b.URL(), "").Health(context.Background())
		if apiErr, ok := errors.AsType[*occulited.APIError](err); !ok || apiErr.RetryAfter != want {
			t.Errorf("Retry-After %s: %v, want %v", value, apiErr, want)
		}
	}
}

func TestTransportPassesOtherAnswersThrough(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status int
		body   string
	}{
		{503, "plain text outage"},
		{503, `{"error":"busy"}`},
		{403, `{"error":"pairing-off","message":"x"}`},
		{404, `{"error":"unknown-object"}`},
	} {
		srv, _ := recorder(t, tc.status, tc.body, nil)
		c := newClient(t, srv.URL, "t")
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, http.NoBody)
		resp, err := c.HTTPClient().Do(req)
		if err != nil {
			t.Errorf("%d %s: %v", tc.status, tc.body, err)
			continue
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != tc.status || string(b) != tc.body {
			t.Errorf("got %d %q, want %d %q", resp.StatusCode, b, tc.status, tc.body)
		}
	}
}

// TestNewTransportWrapsACallersRoundTripper: the exported transport adds
// the credential over any round tripper and fails the request when the
// token source fails, before anything reaches the wire.
func TestNewTransportWrapsACallersRoundTripper(t *testing.T) {
	t.Parallel()
	srv, got := recorder(t, http.StatusOK, "{}", nil)
	hc := &http.Client{Transport: occulited.NewTransport(http.DefaultTransport, occulited.StaticToken("olt_x"))}
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, http.NoBody)
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if a := got()[0].auth; a != "Bearer olt_x" {
		t.Errorf("auth %q", a)
	}
	broken := &http.Client{Transport: occulited.NewTransport(http.DefaultTransport, func() (string, error) {
		return "", errors.New("vault sealed")
	})}
	req, _ = http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, http.NoBody)
	if resp, err := broken.Do(req); err == nil || !strings.Contains(err.Error(), "vault sealed") {
		if err == nil {
			_ = resp.Body.Close()
		}
		t.Errorf("token source failure: %v", err)
	}
	if len(got()) != 1 {
		t.Errorf("%d requests, want the failing one kept off the wire", len(got()))
	}
}

// xmlrpcResponse is a minimal XML-RPC method response, as the proxy
// forwards it from the interface process.
const xmlrpcResponse = `<?xml version="1.0"?><methodResponse><params><param><value><array><data></data></array></value></param></params></methodResponse>`

// TestXMLRPCThroughTheTransport drives the proxy path the way an XML-RPC
// client does, with the client's HTTP client: a forwarded answer passes
// through untouched, and a down interface process is a connection
// failure carrying the box's code.
func TestXMLRPCThroughTheTransport(t *testing.T) {
	t.Parallel()
	var down bool
	var mu sync.Mutex
	b := newBox(t, map[string]http.HandlerFunc{
		"POST /api/rpc/v1/xmlrpc/" + bidcosRF: func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			d := down
			mu.Unlock()
			if d {
				writeJSON(w, http.StatusServiceUnavailable, `{"error":"down","message":"BidCos-RF is not running"}`)
				return
			}
			w.Header().Set("Content-Type", "text/xml")
			_, _ = io.WriteString(w, xmlrpcResponse)
		},
	})
	c := newClient(t, b.URL(), testToken)
	post := func() (*http.Response, error) {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, c.XMLRPCURL(bidcosRF),
			strings.NewReader(`<?xml version="1.0"?><methodCall><methodName>listDevices</methodName><params></params></methodCall>`))
		req.Header.Set("Content-Type", "text/xml")
		return c.HTTPClient().Do(req)
	}
	resp, err := post()
	if err != nil {
		t.Fatalf("listDevices: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != xmlrpcResponse {
		t.Errorf("answer %q", body)
	}
	if r := b.last(t); r.auth != "Bearer "+testToken || !strings.Contains(r.body, "listDevices") {
		t.Errorf("request %+v", r)
	}
	mu.Lock()
	down = true
	mu.Unlock()
	resp, err = post()
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("a down interface answered")
	}
	var apiErr *occulited.APIError
	if !errors.Is(err, hmrpc.ErrNoConnection) || !errors.As(err, &apiErr) || apiErr.Code != occulited.CodeDown ||
		apiErr.Method != http.MethodPost || apiErr.Path != "/api/rpc/v1/xmlrpc/BidCos-RF" {
		t.Errorf("down interface: %v", err)
	}
}

// TestCallErrorsCarryTheContext pins the module's error contract: a call's
// error names protocol occulited, the path and the host.
func TestCallErrorsCarryTheContext(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{
		"GET /api/system/v1/status": answer(http.StatusInternalServerError, `{"error":"internal","message":"boom"}`),
	})
	_, err := newClient(t, b.URL(), testToken).Status(context.Background())
	cc, ok := hmrpc.ErrorContext(err)
	if !ok || cc.Protocol != hmrpc.Occulited || cc.Method != "/api/system/v1/status" || !strings.HasPrefix(b.URL(), "http://"+cc.Host) {
		t.Fatalf("context %+v %v of %v", cc, ok, err)
	}
	var apiErr *occulited.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusInternalServerError || apiErr.Code != "internal" ||
		apiErr.Error() != "occulited: GET /api/system/v1/status: http 500 internal: boom" {
		t.Errorf("api error %v", err)
	}
}

// TestAPIErrorKeepsANonJSONBody: an answer that is not the JSON error shape
// keeps its text, cut to 200 bytes, as the message.
func TestAPIErrorKeepsANonJSONBody(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("x", 300)
	b := newBox(t, map[string]http.HandlerFunc{
		"GET /api/system/v1/status": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "soon")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = io.WriteString(w, "  "+long+"  ")
		},
	})
	_, err := newClient(t, b.URL(), "").Status(context.Background())
	var apiErr *occulited.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != "" || apiErr.Message != long[:200] || apiErr.RetryAfter != 0 {
		t.Fatalf("api error %+v", apiErr)
	}
}

// TestAPIErrorMatchesThePackageSentinels pins the code-to-sentinel table
// on both sides: the matching status and code match, a neighbour does not.
func TestAPIErrorMatchesThePackageSentinels(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		err    *occulited.APIError
		target error
		want   bool
	}{
		{&occulited.APIError{Status: 429, Code: occulited.CodeTooManyStreams}, occulited.ErrTooManyStreams, true},
		{&occulited.APIError{Status: 409, Code: occulited.CodeRevisionConflict}, occulited.ErrRevisionConflict, true},
		{&occulited.APIError{Status: 404, Code: occulited.CodeUnknownObject}, occulited.ErrUnknownObject, true},
		{&occulited.APIError{Status: 404, Code: occulited.CodeUnknownGroup}, occulited.ErrUnknownGroup, true},
		{&occulited.APIError{Status: 404, Code: occulited.CodeUnknownGroup}, occulited.ErrUnknownObject, false},
		{&occulited.APIError{Status: 409, Code: occulited.CodeBusy}, occulited.ErrRevisionConflict, false},
		{&occulited.APIError{Status: 503, Code: "busy"}, hmrpc.ErrNoConnection, false},
		{&occulited.APIError{Status: 403}, occulited.ErrScopeMissing, false},
		{&occulited.APIError{Status: 500}, hmrpc.ErrAuthFailure, false},
	} {
		if got := errors.Is(tc.err, tc.target); got != tc.want {
			t.Errorf("errors.Is(%+v, %v) = %v, want %v", tc.err, tc.target, got, tc.want)
		}
	}
	sm := &occulited.ScopeMissingError{Scope: "power"}
	if sm.Error() != "credential lacks scope power" {
		t.Errorf("scope error %q", sm.Error())
	}
}

// TestLoggerIsOptional: a configured logger receives the stream readers'
// debug lines, and a nil one discards them.
func TestLoggerIsOptional(t *testing.T) {
	t.Parallel()
	var buf strings.Builder
	var mu sync.Mutex
	logger := slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return buf.Write(p)
	}), &slog.HandlerOptions{Level: slog.LevelDebug}))
	b := newBox(t, nil)
	c, err := occulited.New(occulited.Config{BaseURL: b.URL(), Logger: logger, Timeout: waitMsg})
	if err != nil {
		t.Fatal(err)
	}
	s := openEvents(t, c, occulited.EventsOptions{})
	waitKind(t, s, occulited.KindClosed)
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(buf.String(), "stream ended") {
		t.Errorf("log %q", buf.String())
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }
