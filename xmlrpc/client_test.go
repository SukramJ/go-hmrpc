// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// staticServer answers every request with the given status and body.
func staticServer(t *testing.T, status int, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/xml; charset=ISO-8859-1")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// respondServer decodes each call and answers with fn's response.
func respondServer(t *testing.T, fn func(*MethodCall) *MethodResponse) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call, err := DecodeCall(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var body bytes.Buffer
		if err := EncodeResponse(&body, fn(call)); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/xml; charset=ISO-8859-1")
		_, _ = w.Write(body.Bytes())
	}))
	t.Cleanup(srv.Close)
	return srv
}

func newClient(t *testing.T, url string, opts ...Option) *Client {
	t.Helper()
	c, err := NewClient(url, opts...)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c
}

func faultBody(code int, message string) string {
	var buf bytes.Buffer
	_ = EncodeResponse(&buf, &MethodResponse{Fault: &hmrpc.Fault{Code: hmrpc.FaultCode(code), Message: message}})
	return buf.String()
}

func callContext(t *testing.T, err error) hmrpc.Context {
	t.Helper()
	ce, ok := errors.AsType[*hmrpc.ContextError](err)
	if !ok {
		t.Fatalf("err = %v (%T), want a *hmrpc.ContextError in the chain", err, err)
	}
	return ce.Context
}

func TestNewClientValidatesTheEndpointURL(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{"", "ccu:2010", "ftp://ccu:2010/", "http://", "://bad", "/just/a/path"} {
		t.Run(raw, func(t *testing.T) {
			t.Parallel()
			if c, err := NewClient(raw); err == nil {
				t.Fatalf("NewClient(%q) = %v, want an error", raw, c)
			}
		})
	}
	for _, raw := range []string{"http://ccu:2010/", "https://ccu:42010", "http://127.0.0.1:2001/RPC2"} {
		if _, err := NewClient(raw); err != nil {
			t.Errorf("NewClient(%q): %v", raw, err)
		}
	}
}

func TestNewClientRefusesANilHTTPClient(t *testing.T) {
	t.Parallel()
	if _, err := NewClient("http://ccu:2010/", WithHTTPClient(nil)); err == nil {
		t.Fatal("WithHTTPClient(nil) must be refused")
	}
}

func TestNewClientFallsBackOnNilObserverAndNonPositiveLimit(t *testing.T) {
	t.Parallel()
	srv := respondServer(t, func(*MethodCall) *MethodResponse {
		return &MethodResponse{Params: []value.Value{value.String("ok")}}
	})
	c := newClient(t, srv.URL, WithObserver(nil), WithResponseLimit(-5))
	if _, err := c.Call(t.Context(), "ping"); err != nil {
		t.Fatalf("Call with default observer and limit: %v", err)
	}
}

func TestClientImplementsCaller(t *testing.T) {
	t.Parallel()
	var _ hmrpc.Caller = (*Client)(nil)
}

func TestClientCallReturnsTheFirstResultParam(t *testing.T) {
	t.Parallel()
	srv := respondServer(t, func(c *MethodCall) *MethodResponse {
		if c.Method != "getValue" {
			return &MethodResponse{Fault: &hmrpc.Fault{Code: -1, Message: "wrong method"}}
		}
		return &MethodResponse{Params: []value.Value{value.Int(42), value.Int(43)}}
	})
	v, err := newClient(t, srv.URL, WithInterface("HmIP-RF")).
		Call(t.Context(), "getValue", value.String("ABC:1"), value.String("LEVEL"))
	if err != nil {
		t.Fatal(err)
	}
	if n, err := value.AsInt(v); err != nil || n != 42 {
		t.Fatalf("result = %v err = %v", v, err)
	}
}

func TestClientCallAnswersNilForAVoidResponse(t *testing.T) {
	t.Parallel()
	srv := staticServer(t, http.StatusOK, `<?xml version="1.0"?><methodResponse><params/></methodResponse>`)
	v, err := newClient(t, srv.URL).Call(t.Context(), "setValue")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := v.(value.Nil); !ok {
		t.Fatalf("result = %T, want value.Nil", v)
	}
}

func TestClientCallDecodesNestedResults(t *testing.T) {
	t.Parallel()
	srv := respondServer(t, func(*MethodCall) *MethodResponse {
		return &MethodResponse{Params: []value.Value{value.Struct{Members: []value.Member{
			{Name: "a", Value: value.Struct{Members: []value.Member{{Name: "b", Value: value.Int(1)}}}},
			{Name: "list", Value: value.Array{value.Int(7), value.String("hi"), value.Bool(true), value.Double(3.14)}},
		}}}}
	})
	v, err := newClient(t, srv.URL).Call(t.Context(), "getParams")
	if err != nil {
		t.Fatal(err)
	}
	a, _ := value.Field[value.Struct](v, "a")
	if b, err := value.Field[value.Int](a, "b"); err != nil || b != 1 {
		t.Fatalf("a.b = %v err = %v", b, err)
	}
	list, err := value.Field[value.Array](v, "list")
	if err != nil || len(list) != 4 {
		t.Fatalf("list = %v err = %v", list, err)
	}
	wantKinds := []value.Kind{value.KindInt, value.KindString, value.KindBool, value.KindDouble}
	for i, k := range wantKinds {
		if list[i].Kind() != k {
			t.Errorf("list[%d] kind = %s, want %s", i, list[i].Kind(), k)
		}
	}
}

func TestClientCallReturnsAFaultAsATypedError(t *testing.T) {
	t.Parallel()
	srv := staticServer(t, http.StatusOK, faultBody(-3, "unknown device"))
	_, err := newClient(t, srv.URL, WithInterface("HmIP-RF")).Call(t.Context(), "setValue")
	fault, ok := errors.AsType[*hmrpc.Fault](err)
	if !ok {
		t.Fatalf("err = %v (%T), want a *hmrpc.Fault in the chain", err, err)
	}
	if fault.Code != hmrpc.FaultUnknownParamset || fault.Message != "unknown device" {
		t.Fatalf("fault = %+v", fault)
	}
	if !errors.Is(err, hmrpc.ErrClientException) {
		t.Error("a fault must match ErrClientException")
	}
	if !strings.Contains(err.Error(), "-3") || !strings.Contains(err.Error(), "unknown device") {
		t.Errorf("error string %q must carry code and message", err)
	}
	cc := callContext(t, err)
	if cc.Protocol != hmrpc.XMLRPC || cc.Method != "setValue" || cc.Interface != "HmIP-RF" {
		t.Fatalf("context = %+v", cc)
	}
}

func TestClientCallKeepsTransientFaultCodes(t *testing.T) {
	t.Parallel()
	for _, code := range []hmrpc.FaultCode{hmrpc.FaultDutyCycle, hmrpc.FaultTransmissionPending} {
		srv := staticServer(t, http.StatusOK, faultBody(int(code), "pending"))
		_, err := newClient(t, srv.URL).Call(t.Context(), "setValue")
		fault, ok := errors.AsType[*hmrpc.Fault](err)
		if !ok || fault.Code != code || !fault.Code.Transient() {
			t.Fatalf("code %d: err = %v", code, err)
		}
	}
}

func TestClientCallMapsHTTPStatusesToSentinels(t *testing.T) {
	t.Parallel()
	cases := []struct {
		status int
		want   error
	}{
		{http.StatusUnauthorized, hmrpc.ErrAuthFailure},
		{http.StatusForbidden, hmrpc.ErrAuthFailure},
		{http.StatusInternalServerError, hmrpc.ErrInternalBackendException},
		{http.StatusBadGateway, hmrpc.ErrInternalBackendException},
		{http.StatusNotFound, hmrpc.ErrClientException},
		{http.StatusBadRequest, hmrpc.ErrClientException},
		{http.StatusMovedPermanently, hmrpc.ErrClientException},
	}
	for _, tc := range cases {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			t.Parallel()
			srv := staticServer(t, tc.status, "server said no")
			c := newClient(t, srv.URL, WithInterface("HmIP-RF"), WithHTTPClient(&http.Client{
				CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			}))
			_, err := c.Call(t.Context(), "init")
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if cc := callContext(t, err); cc.Method != "init" || cc.Interface != "HmIP-RF" {
				t.Fatalf("context = %+v", cc)
			}
		})
	}
}

func TestClientCallReportsARefusedDialAsNoConnection(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close() // the port is now closed
	_, err := newClient(t, url).Call(t.Context(), "ping")
	if !errors.Is(err, hmrpc.ErrNoConnection) {
		t.Fatalf("err = %v, want ErrNoConnection", err)
	}
	if errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatal("a refused dial never sent the call; it must not read as a lost reply")
	}
}

// A CCU that reads the whole call and drops the connection before answering
// has received it: the error must say the reply was lost, so a retry layer
// does not send a write again.
func TestClientCallReportsAReplyLostAfterTheCallWasSent(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		_ = conn.Close()
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := newClient(t, srv.URL).Call(ctx, "setValue",
		value.String("0001D3C99C3C93:1"), value.String("PRESS_SHORT"), value.Bool(true))
	if !errors.Is(err, hmrpc.ErrReplyLost) || !errors.Is(err, hmrpc.ErrNoConnection) {
		t.Fatalf("err = %v, want ErrReplyLost (which wraps ErrNoConnection)", err)
	}
}

func TestClientCallHonoursContextDeadline(t *testing.T) {
	t.Parallel()
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-block }))
	defer srv.Close()
	defer close(block)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err := newClient(t, srv.URL).Call(ctx, "ping")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded in the chain", err)
	}
	if !errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatalf("err = %v, want ErrReplyLost: the call was written before the deadline", err)
	}
}

func TestClientCallRefusesAnOversizedResponse(t *testing.T) {
	t.Parallel()
	big := strings.Repeat("x", 2048)
	srv := respondServer(t, func(*MethodCall) *MethodResponse {
		return &MethodResponse{Params: []value.Value{value.String(big)}}
	})
	_, err := newClient(t, srv.URL, WithResponseLimit(64)).Call(t.Context(), "big")
	if !errors.Is(err, hmrpc.ErrClientException) || !strings.Contains(err.Error(), "exceeds 64 bytes") {
		t.Fatalf("err = %v, want an ErrClientException naming the limit", err)
	}
	// A response of exactly the limit still passes.
	srv2 := respondServer(t, func(*MethodCall) *MethodResponse { return &MethodResponse{} })
	var want bytes.Buffer
	_ = EncodeResponse(&want, &MethodResponse{})
	if _, err := newClient(t, srv2.URL, WithResponseLimit(int64(want.Len()))).Call(t.Context(), "ok"); err != nil {
		t.Fatalf("response of exactly the limit: %v", err)
	}
}

func TestClientCallRejectsAMalformedResponseAsErrMalformed(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"empty":   "",
		"garbage": "<html>not xml-rpc</html>",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := staticServer(t, http.StatusOK, body)
			_, err := newClient(t, srv.URL).Call(t.Context(), "ping")
			if !errors.Is(err, hmrpc.ErrMalformed) || !errors.Is(err, hmrpc.ErrClientException) {
				t.Fatalf("err = %v, want ErrMalformed", err)
			}
		})
	}
}

func TestClientCallDecodesAnISO88591ResponseBody(t *testing.T) {
	t.Parallel()
	body := "<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?><methodResponse><params><param><value><string>K\xfcche</string></value></param></params></methodResponse>"
	srv := staticServer(t, http.StatusOK, body)
	v, err := newClient(t, srv.URL).Call(t.Context(), "getName")
	if err != nil {
		t.Fatal(err)
	}
	if s, _ := value.AsString(v); s != "Küche" {
		t.Fatalf("string = %q, want Küche", s)
	}
}

func TestClientCallSendsTheRequestHeadersAndBody(t *testing.T) {
	t.Parallel()
	type seen struct {
		method, contentType, accept, contentLength, path string
		body                                             []byte
	}
	var got atomic.Pointer[seen]
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got.Store(&seen{r.Method, r.Header.Get("Content-Type"), r.Header.Get("Accept"), r.Header.Get("Content-Length"), r.URL.Path, body})
		_ = EncodeResponse(w, &MethodResponse{Params: []value.Value{value.Nil{}}})
	}))
	defer srv.Close()
	_, err := newClient(t, srv.URL+"/RPC2").Call(t.Context(), "testMethod", value.String("a"), value.Int(42))
	if err != nil {
		t.Fatal(err)
	}
	s := got.Load()
	if s.method != http.MethodPost || s.path != "/RPC2" {
		t.Errorf("request = %s %s", s.method, s.path)
	}
	if s.contentType != "text/xml; charset=ISO-8859-1" || s.accept != "text/xml" {
		t.Errorf("content-type %q accept %q", s.contentType, s.accept)
	}
	if s.contentLength != strconv.Itoa(len(s.body)) {
		t.Errorf("content-length %q for a %d byte body", s.contentLength, len(s.body))
	}
	call, err := DecodeCall(bytes.NewReader(s.body))
	if err != nil {
		t.Fatal(err)
	}
	if call.Method != "testMethod" || len(call.Params) != 2 {
		t.Fatalf("call = %+v", call)
	}
	if s0, _ := value.AsString(call.Params[0]); s0 != "a" {
		t.Errorf("params out of order: %v", call.Params)
	}
	if n, _ := value.AsInt(call.Params[1]); n != 42 {
		t.Errorf("params out of order: %v", call.Params)
	}
}

func TestClientCallSendsBasicAuthOnlyWhenConfigured(t *testing.T) {
	t.Parallel()
	var user, pass atomic.Value
	var hasAuth atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		hasAuth.Store(ok)
		user.Store(u)
		pass.Store(p)
		_ = EncodeResponse(w, &MethodResponse{Params: []value.Value{value.String("ok")}})
	}))
	defer srv.Close()

	if _, err := newClient(t, srv.URL, WithBasicAuth("alice", "sekret")).Call(t.Context(), "ping"); err != nil {
		t.Fatal(err)
	}
	if !hasAuth.Load() || user.Load() != "alice" || pass.Load() != "sekret" {
		t.Fatalf("auth = %v %v %v", hasAuth.Load(), user.Load(), pass.Load())
	}
	if _, err := newClient(t, srv.URL).Call(t.Context(), "ping"); err != nil {
		t.Fatal(err)
	}
	if hasAuth.Load() {
		t.Fatal("an Authorization header was sent without configured credentials")
	}
}

func TestClientCallUsesTheConfiguredHTTPClient(t *testing.T) {
	t.Parallel()
	var used atomic.Bool
	hc := &http.Client{Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		used.Store(true)
		return http.DefaultTransport.RoundTrip(r)
	})}
	srv := respondServer(t, func(*MethodCall) *MethodResponse { return &MethodResponse{} })
	if _, err := newClient(t, srv.URL, WithHTTPClient(hc)).Call(t.Context(), "ping"); err != nil {
		t.Fatal(err)
	}
	if !used.Load() {
		t.Fatal("the configured HTTP client was not used")
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// The refusal must precede the wire, and it must survive the client's own
// error decoration, which is where callers match it.
func TestClientCallRefusesAnUnencodableParamBeforeSending(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()
	_, err := newClient(t, srv.URL, WithInterface("HmIP-RF")).Call(t.Context(), "setValue", value.String("€"))
	if !errors.Is(err, hmrpc.ErrUnencodableString) {
		t.Fatalf("err = %v, want ErrUnencodableString", err)
	}
	if cc := callContext(t, err); cc.Method != "setValue" {
		t.Fatalf("context = %+v", cc)
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("the server was hit %d times; the refusal must precede the wire", n)
	}
}

func TestClientCallRefusesAMissingParamBeforeSending(t *testing.T) {
	t.Parallel()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()
	if _, err := newClient(t, srv.URL).Call(t.Context(), "setValue", nil); err == nil {
		t.Fatal("a nil param must be refused")
	}
	if hits.Load() != 0 {
		t.Fatal("the server must not be hit")
	}
}

// recordingObserver records every Start and End of a client.
type recordingObserver struct {
	mu     sync.Mutex
	starts []hmrpc.Context
	ends   []hmrpc.Result
	spans  []hmrpc.Span
}

type spanToken struct{ n int }

func (o *recordingObserver) Start(_ context.Context, call hmrpc.Context) hmrpc.Span {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.starts = append(o.starts, call)
	return &spanToken{n: len(o.starts)}
}

func (o *recordingObserver) End(span hmrpc.Span, res hmrpc.Result) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.spans = append(o.spans, span)
	o.ends = append(o.ends, res)
}

func TestClientObserverSeesEachCallOnceWithItsOwnSpan(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call, err := DecodeCall(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if call.Method == "fail" {
			_ = EncodeResponse(w, &MethodResponse{Fault: &hmrpc.Fault{Code: -1, Message: "no"}})
			return
		}
		if call.Method == "ok" {
			// Longer than the coarsest system clock tick (15.6 ms on
			// Windows), so a measured duration cannot round to zero.
			time.Sleep(20 * time.Millisecond)
		}
		_ = EncodeResponse(w, &MethodResponse{Params: []value.Value{value.Int(1)}})
	}))
	defer srv.Close()
	obs := &recordingObserver{}
	c := newClient(t, srv.URL, WithObserver(obs), WithInterface("BidCos-RF"))

	if _, err := c.Call(t.Context(), "ok"); err != nil {
		t.Fatal(err)
	}
	_, failErr := c.Call(t.Context(), "fail")
	if failErr == nil {
		t.Fatal("expected a fault")
	}
	_, refusedErr := c.Call(t.Context(), "refused", value.String("€"))
	if refusedErr == nil {
		t.Fatal("expected a refusal")
	}

	if len(obs.starts) != 3 || len(obs.ends) != 3 {
		t.Fatalf("starts = %d, ends = %d, want 3 each: one pair per call", len(obs.starts), len(obs.ends))
	}
	for i, m := range []string{"ok", "fail", "refused"} {
		st := obs.starts[i]
		if st.Method != m || st.Protocol != hmrpc.XMLRPC || st.Interface != "BidCos-RF" || st.Host == "" {
			t.Errorf("start %d = %+v", i, st)
		}
		if tok, ok := obs.spans[i].(*spanToken); !ok || tok.n != i+1 {
			t.Errorf("end %d got span %v, want the span Start returned", i, obs.spans[i])
		}
	}
	if obs.ends[0].Err != nil {
		t.Errorf("successful call reported %v", obs.ends[0].Err)
	}
	if obs.ends[0].Duration <= 0 {
		t.Errorf("duration = %v", obs.ends[0].Duration)
	}
	if obs.ends[1].Err == nil || !errors.Is(obs.ends[1].Err, hmrpc.ErrClientException) {
		t.Errorf("fault end = %v", obs.ends[1].Err)
	}
	if _, ok := errors.AsType[*hmrpc.ContextError](obs.ends[1].Err); !ok {
		t.Error("the observer must see the error already wrapped in a ContextError")
	}
	if !errors.Is(obs.ends[2].Err, hmrpc.ErrUnencodableString) {
		t.Errorf("refusal end = %v", obs.ends[2].Err)
	}
}

func TestClientIsSafeForConcurrentCalls(t *testing.T) {
	t.Parallel()
	srv := respondServer(t, func(c *MethodCall) *MethodResponse {
		return &MethodResponse{Params: []value.Value{c.Params[0]}}
	})
	c := newClient(t, srv.URL)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			v, err := c.Call(t.Context(), "echo", value.Int(int32(i)))
			if n, _ := value.AsInt(v); err != nil || n != i {
				t.Errorf("call %d: v = %v err = %v", i, v, err)
			}
		})
	}
	wg.Wait()
}
