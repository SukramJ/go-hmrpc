// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// pair is a Server over a Mux and a Client pointed at it.
type pair struct {
	mux    *hmrpc.Mux
	srv    *httptest.Server
	client *Client
}

func newPair(t *testing.T, opts ...ServerOption) *pair {
	t.Helper()
	mux := hmrpc.NewMux()
	srv := httptest.NewServer(NewServer(mux, opts...))
	t.Cleanup(srv.Close)
	return &pair{mux: mux, srv: srv, client: newClient(t, srv.URL, WithInterface("HmIP-RF"))}
}

func (p *pair) post(t *testing.T, body string) (code int, text string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, p.srv.URL, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "text/xml")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(raw)
}

func TestServerRoundTripsAMethodCall(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	var sawAddress atomic.Value
	p.mux.Handle("getValue", func(_ context.Context, params []value.Value) (value.Value, error) {
		addr, _ := value.AsString(params[0])
		sawAddress.Store(addr)
		return value.Int(100), nil
	})
	v, err := p.client.Call(t.Context(), "getValue", value.String("ABC:1"), value.String("LEVEL"))
	if err != nil {
		t.Fatal(err)
	}
	if n, err := value.AsInt(v); err != nil || n != 100 {
		t.Fatalf("result = %v err = %v", v, err)
	}
	if sawAddress.Load() != "ABC:1" {
		t.Fatalf("handler saw address %v", sawAddress.Load())
	}
}

func TestServerAnswersAHandlerFaultAsAFaultKeepingItsCode(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	p.mux.Handle("bad", func(context.Context, []value.Value) (value.Value, error) {
		return nil, &hmrpc.Fault{Code: hmrpc.FaultInvalidParameter, Message: "bad param"}
	})
	_, err := p.client.Call(t.Context(), "bad")
	fault, ok := errors.AsType[*hmrpc.Fault](err)
	if !ok || fault.Code != hmrpc.FaultInvalidParameter || fault.Message != "bad param" {
		t.Fatalf("err = %v", err)
	}
}

func TestServerAnswersAWrappedFaultThroughFaultFrom(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	p.mux.Handle("wrapped", func(context.Context, []value.Value) (value.Value, error) {
		return nil, fmt.Errorf("while serving: %w", &hmrpc.Fault{Code: -7, Message: "inner"})
	})
	_, err := p.client.Call(t.Context(), "wrapped")
	if fault, ok := errors.AsType[*hmrpc.Fault](err); !ok || fault.Code != -7 || fault.Message != "inner" {
		t.Fatalf("err = %v", err)
	}
}

func TestServerAnswersAPlainErrorAsGeneralFault(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	p.mux.Handle("boom", func(context.Context, []value.Value) (value.Value, error) {
		return nil, errors.New("runtime oops")
	})
	_, err := p.client.Call(t.Context(), "boom")
	fault, ok := errors.AsType[*hmrpc.Fault](err)
	if !ok || fault.Code != hmrpc.FaultGeneral || !strings.Contains(fault.Message, "runtime oops") {
		t.Fatalf("err = %v", err)
	}
}

func TestServerAnswersAnUnknownMethodWithMethodNotFound(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	_, err := p.client.Call(t.Context(), "what")
	if fault, ok := errors.AsType[*hmrpc.Fault](err); !ok || fault.Code != hmrpc.FaultMethodNotFound {
		t.Fatalf("err = %v, want fault %d", err, hmrpc.FaultMethodNotFound)
	}
}

func TestServerAnswersANilResultAsNilElement(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	p.mux.Handle("void", func(context.Context, []value.Value) (value.Value, error) { return nil, nil })
	v, err := p.client.Call(t.Context(), "void")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := v.(value.Nil); !ok {
		t.Fatalf("result = %T, want value.Nil", v)
	}
	// The raw answer carries an explicit <nil> rather than an empty <params/>.
	status, body := p.post(t, `<methodCall><methodName>void</methodName></methodCall>`)
	if status != http.StatusOK || !strings.Contains(body, "<param><value><nil></nil></value></param>") {
		t.Fatalf("status %d body %q", status, body)
	}
}

func TestServerAnswersWithAnISO88591XMLContentType(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	p.mux.Handle("name", func(context.Context, []value.Value) (value.Value, error) { return value.String("Küche"), nil })
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, p.srv.URL,
		strings.NewReader(`<methodCall><methodName>name</methodName></methodCall>`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if ct := resp.Header.Get("Content-Type"); ct != "text/xml; charset=ISO-8859-1" {
		t.Errorf("Content-Type = %q", ct)
	}
	if !bytes.Contains(raw, []byte("K\xfcche")) {
		t.Errorf("umlaut is not a single ISO-8859-1 byte: %q", raw)
	}
}

func TestServerRejectsEveryMethodButPOST(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	for _, m := range []string{http.MethodGet, http.MethodPut, http.MethodDelete, http.MethodHead} {
		req, err := http.NewRequestWithContext(t.Context(), m, p.srv.URL, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("%s: status = %d, want 405", m, resp.StatusCode)
		}
	}
}

func TestServerAnswersAnUndecodableRequestWith400(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	status, body := p.post(t, "not xml at all")
	if status != http.StatusBadRequest || !strings.Contains(body, "decode request failed") {
		t.Fatalf("status %d body %q", status, body)
	}
}

func TestServerAnswersAnOversizedRequestWith400(t *testing.T) {
	t.Parallel()
	var called atomic.Bool
	p := newPair(t, WithRequestLimit(128))
	p.mux.Handle("big", func(context.Context, []value.Value) (value.Value, error) {
		called.Store(true)
		return nil, nil
	})
	status, _ := p.post(t, `<methodCall><methodName>big</methodName><params><param><value><string>`+
		strings.Repeat("x", 4096)+`</string></value></param></params></methodCall>`)
	if status != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", status)
	}
	if called.Load() {
		t.Fatal("the handler ran for a request over the limit")
	}
	// A small request still passes under the same limit.
	if _, err := p.client.Call(t.Context(), "big"); err != nil {
		t.Fatalf("request under the limit: %v", err)
	}
}

func TestServerFallsBackOnNonPositiveLimit(t *testing.T) {
	t.Parallel()
	p := newPair(t, WithRequestLimit(0))
	p.mux.Handle("echo", func(_ context.Context, params []value.Value) (value.Value, error) { return params[0], nil })
	if _, err := p.client.Call(t.Context(), "echo", value.String(strings.Repeat("x", 1024))); err != nil {
		t.Fatalf("a non-positive limit must fall back to the default: %v", err)
	}
}

func TestServerRefusesAResponseItCannotEncodeWith500(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	p := newPair(t, WithLogger(logger))
	p.mux.Handle("euro", func(context.Context, []value.Value) (value.Value, error) { return value.String("€"), nil })
	_, err := p.client.Call(t.Context(), "euro")
	if !errors.Is(err, hmrpc.ErrInternalBackendException) {
		t.Fatalf("err = %v, want ErrInternalBackendException (HTTP 500)", err)
	}
	if !strings.Contains(logs.String(), "encode response") {
		t.Errorf("log = %q, want the encode failure", logs.String())
	}
}

func TestServerLogsFaultsAndDecodeFailuresAtDebug(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	p := newPair(t, WithLogger(logger))
	p.mux.Handle("bad", func(context.Context, []value.Value) (value.Value, error) {
		return nil, &hmrpc.Fault{Code: -5, Message: "nope"}
	})
	_, _ = p.client.Call(t.Context(), "bad")
	p.post(t, "garbage")
	out := logs.String()
	for _, want := range []string{"xmlrpc: fault", "method=bad", "code=-5", "xmlrpc: decode request"} {
		if !strings.Contains(out, want) {
			t.Errorf("log %q lacks %q", out, want)
		}
	}
}

func TestServerStaysSilentWithoutALogger(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	if status, _ := p.post(t, "garbage"); status != http.StatusBadRequest {
		t.Fatalf("status = %d", status)
	}
}

// system.multicall answers a void sub-call with true, never <nil>. The same
// answer must hold over the XML-RPC wire through Server and Client, and a
// failing sub-call must come back in line as a fault struct without aborting
// the batch.
func TestServerMulticallOverHTTPAnswersVoidAsTrueAndFaultsInline(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	p.mux.Handle("event", func(context.Context, []value.Value) (value.Value, error) { return value.Nil{}, nil })
	p.mux.Handle("ok", func(_ context.Context, params []value.Value) (value.Value, error) {
		n, _ := value.AsInt(params[0])
		return value.Int(int32(n * 2)), nil //nolint:gosec // small test values
	})
	p.mux.Handle("bad", func(context.Context, []value.Value) (value.Value, error) {
		return nil, &hmrpc.Fault{Code: -7, Message: "boom"}
	})
	call := func(name string, params ...value.Value) value.Value {
		return value.Struct{Members: []value.Member{
			{Name: "methodName", Value: value.String(name)},
			{Name: "params", Value: value.Array(params)},
		}}
	}
	batch := value.Array{call("event"), call("ok", value.Int(21)), call("bad"), call("event"), call("ok", value.Int(50))}

	// Raw wire: no <nil> may reach the remote.
	var reqBody bytes.Buffer
	if err := EncodeCall(&reqBody, &MethodCall{Method: "system.multicall", Params: []value.Value{batch}}); err != nil {
		t.Fatal(err)
	}
	status, wire := p.post(t, reqBody.String())
	if status != http.StatusOK || strings.Contains(wire, "<nil") {
		t.Fatalf("status %d, wire carries <nil>:\n%s", status, wire)
	}

	got, err := p.client.Call(t.Context(), "system.multicall", batch)
	if err != nil {
		t.Fatal(err)
	}
	results, err := value.AsArray(got)
	if err != nil || len(results) != 5 {
		t.Fatalf("results = %v err = %v", got, err)
	}
	wrapped := func(i int) value.Value {
		t.Helper()
		a, err := value.AsArray(results[i])
		if err != nil || len(a) != 1 {
			t.Fatalf("result %d = %#v, want a one-element array", i, results[i])
		}
		return a[0]
	}
	if wrapped(0) != value.Bool(true) || wrapped(3) != value.Bool(true) {
		t.Errorf("void sub-calls = %v, %v, want true", wrapped(0), wrapped(3))
	}
	if wrapped(1) != value.Int(42) || wrapped(4) != value.Int(100) {
		t.Errorf("results = %v, %v", wrapped(1), wrapped(4))
	}
	code, err := value.Field[value.Int](results[2], "faultCode")
	if err != nil || code != -7 {
		t.Fatalf("faultCode = %v err = %v", code, err)
	}
	if msg, _ := value.Field[value.String](results[2], "faultString"); msg != "boom" {
		t.Fatalf("faultString = %q", msg)
	}
}

func TestServerServesAnyHandlerNotJustAMux(t *testing.T) {
	t.Parallel()
	h := hmrpc.HandlerFunc(func(_ context.Context, method string, params []value.Value) (value.Value, error) {
		return value.String(fmt.Sprintf("%s/%d", method, len(params))), nil
	})
	srv := httptest.NewServer(NewServer(h))
	defer srv.Close()
	v, err := newClient(t, srv.URL).Call(t.Context(), "anything", value.Int(1), value.Int(2))
	if err != nil {
		t.Fatal(err)
	}
	if s, _ := value.AsString(v); s != "anything/2" {
		t.Fatalf("result = %q", s)
	}
}

func TestServerDropsTheConnectionWhenTheHandlerAsksTo(t *testing.T) {
	t.Parallel()
	p := newPair(t)
	p.mux.Handle("init", func(context.Context, []value.Value) (value.Value, error) {
		return nil, fmt.Errorf("simulated crash: %w", hmrpc.ErrDropConnection)
	})
	_, err := p.client.Call(t.Context(), "init", value.String("http://x"), value.String("id"))
	if !errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatalf("Call = %v; want hmrpc.ErrReplyLost", err)
	}
	var f *hmrpc.Fault
	if errors.As(err, &f) {
		t.Fatalf("Call answered fault %v; want no answer", f)
	}
}

// TestServerSendsContentLengthOnALargeAnswer pins the length header on an
// answer large enough for net/http to chunk it otherwise: rfd's and
// hs485d's client drops an answer without Content-length, so a long
// listDevices answer would count as a failed call.
func TestServerSendsContentLengthOnALargeAnswer(t *testing.T) {
	p := newPair(t)
	big := make(value.Array, 0, 200)
	for i := range 200 {
		big = append(big, value.Struct{Members: []value.Member{
			{Name: "ADDRESS", Value: value.String(fmt.Sprintf("ABC%07d", i))}, {Name: "VERSION", Value: value.Int(1)},
		}})
	}
	p.mux.Handle("listDevices", func(context.Context, []value.Value) (value.Value, error) { return big, nil })
	resp, err := http.Post(p.srv.URL, "text/xml", strings.NewReader(
		`<?xml version="1.0"?><methodCall><methodName>listDevices</methodName><params><param><value>id</value></param></params></methodCall>`,
	))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if len(body) < 8<<10 {
		t.Fatalf("answer of %d bytes is too small to be chunked", len(body))
	}
	if resp.ContentLength != int64(len(body)) || len(resp.TransferEncoding) != 0 {
		t.Fatalf("Content-Length %d, Transfer-Encoding %v, body %d bytes", resp.ContentLength, resp.TransferEncoding, len(body))
	}
}

// TestServerAnswersAFaultInsteadOfAnAnswerAboveTheLimit asks for an answer
// larger than the limit: the server stops encoding there and answers a fault.
func TestServerAnswersAFaultInsteadOfAnAnswerAboveTheLimit(t *testing.T) {
	t.Parallel()
	const request = `<methodCall><methodName>big</methodName><params/></methodCall>`
	p := newPair(t)
	p.mux.Handle("big", func(context.Context, []value.Value) (value.Value, error) {
		return value.String(strings.Repeat("x", DefaultResponseLimit)), nil
	})
	status, body := p.post(t, request)
	if status != http.StatusOK || len(body) > 1024 || !strings.Contains(body, "answer exceeds 10485760 bytes") {
		t.Errorf("status %d, answer of %d bytes, want a fault", status, len(body))
	}

	// The option moves the limit both ways; a limit below the size of the
	// fault itself still gets the fault.
	for _, tc := range []struct {
		limit int64
		fault bool
	}{{2 * DefaultResponseLimit, false}, {10, true}, {0, true}} {
		q := newPair(t, WithAnswerLimit(tc.limit))
		q.mux.Handle("big", func(context.Context, []value.Value) (value.Value, error) {
			return value.String(strings.Repeat("x", DefaultResponseLimit)), nil
		})
		status, body := q.post(t, request)
		if status != http.StatusOK || strings.Contains(body, "faultCode") != tc.fault {
			t.Errorf("limit %d: status %d, answer of %d bytes, want a fault: %v", tc.limit, status, len(body), tc.fault)
		}
	}
}

// TestServerRefusesARequestABrowserSends: a browser adds Origin to a POST,
// and Sec-Fetch-Site to a request it considers secure, and a page cannot
// suppress either. The requests rfd sends (OpenCCU-Base
// src/libXmlRpc/src/XmlRpcClient.cpp:402-422) and those captured without a
// Content-Type (hmrpctest/golden/callback-xmlrpc/HmIP-RF) are served.
func TestServerRefusesARequestABrowserSends(t *testing.T) {
	t.Parallel()
	const call = `<?xml version="1.0"?><methodCall><methodName>ping</methodName><params/></methodCall>`
	for _, tc := range []struct {
		name   string
		header http.Header
		want   int
	}{
		{"page of another site", http.Header{"Origin": {"https://example.org"}, "Content-Type": {"text/plain"}}, http.StatusForbidden},
		{"opaque origin", http.Header{"Origin": {"null"}, "Content-Type": {"text/xml"}}, http.StatusForbidden},
		{"empty origin", http.Header{"Origin": {""}}, http.StatusForbidden},
		{"fetch metadata only", http.Header{"Sec-Fetch-Site": {"cross-site"}}, http.StatusForbidden},
		{"rfd", http.Header{"User-Agent": {"XMLRPC++ 0.13"}, "Content-Type": {"text/xml; charset=iso-8859-1"}}, http.StatusOK},
		{"no content type", http.Header{}, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var calls atomic.Int64
			h := hmrpc.HandlerFunc(func(context.Context, string, []value.Value) (value.Value, error) {
				calls.Add(1)
				return value.Bool(true), nil
			})
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(call))
			req.Header = tc.header
			rec := httptest.NewRecorder()
			NewServer(h).ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Errorf("status = %d, want %d", rec.Code, tc.want)
			}
			if served := calls.Load() == 1; served != (tc.want == http.StatusOK) {
				t.Errorf("handler called %d times with status %d", calls.Load(), rec.Code)
			}
		})
	}
}
