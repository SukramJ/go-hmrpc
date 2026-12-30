// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package rega

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
)

func server(t *testing.T, status int, body string, seen func(*http.Request, string)) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if seen != nil {
			seen(r, string(b))
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

const trailer = "<xml><exec>/tclrega.exe</exec><sessionId></sessionId><httpUserAgent>x</httpUserAgent>"

func TestNewClientPathAndURLs(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"http://ccu:8181":        "http://ccu:8181/tclrega.exe",
		"https://ccu:48181/":     "https://ccu:48181/tclrega.exe",
		"http://ccu:8181/custom": "http://ccu:8181/custom",
	} {
		c, err := NewClient(in)
		if err != nil || c.url != want {
			t.Errorf("NewClient(%q) url %q err %v, want %q", in, c.url, err, want)
		}
	}
	for _, bad := range []string{"ftp://ccu", "ccu:8181", "http://", "%zz"} {
		if _, err := NewClient(bad); err == nil {
			t.Errorf("NewClient(%q) accepted", bad)
		}
	}
	if _, err := NewClient("http://ccu", WithHTTPClient(nil)); err == nil {
		t.Error("WithHTTPClient(nil) accepted")
	}
	c, err := NewClient("http://ccu", WithObserver(nil), WithResponseLimit(-1))
	if err != nil || c.observer == nil || c.limit != DefaultResponseLimit {
		t.Errorf("defaults not restored: %v %v %d", err, c.observer, c.limit)
	}
}

func TestRunSendsLatin1ScriptMarkerAndCredentials(t *testing.T) {
	t.Parallel()
	var body, user, pass string
	var ok bool
	url := server(t, 200, "x"+trailer+"<m>true</m></xml>", func(r *http.Request, b string) {
		body = b
		user, pass, ok = r.BasicAuth()
	})
	c, _ := NewClient(url, WithBasicAuth("u", "p"))
	c.marker = func() (string, error) { return "m", nil }
	res, err := c.Run(context.Background(), "WriteLine(\"ä\");")
	if err != nil || res.Output != "x" || len(res.Vars) != 0 {
		t.Fatalf("Run = %+v, %v", res, err)
	}
	if body != "WriteLine(\"\xe4\");\n;\nboolean m = true;" {
		t.Errorf("body %q", body)
	}
	if !ok || user != "u" || pass != "p" {
		t.Errorf("basic auth %q %q %v", user, pass, ok)
	}
}

func TestRunMarkerIsFreshPerRun(t *testing.T) {
	t.Parallel()
	a, err1 := newMarker()
	b, err2 := newMarker()
	if err1 != nil || err2 != nil || a == b || !strings.HasPrefix(a, "hmrpc_done_") || len(a) != len("hmrpc_done_")+16 {
		t.Fatalf("markers %q %q", a, b)
	}
}

func TestRunErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, c := range []struct {
		name   string
		status int
		body   string
		script string
		limit  int64
		want   error
	}{
		{"401", 401, "", "", 0, hmrpc.ErrAuthFailure},
		{"503", 503, "", "", 0, hmrpc.ErrInternalBackendException},
		{"404", 404, "", "", 0, hmrpc.ErrClientException},
		{"no trailer", 200, "hello", "", 0, hmrpc.ErrMalformed},
		{"too large", 200, strings.Repeat("x", 100), "", 10, hmrpc.ErrClientException},
		{"unencodable", 200, "", "WriteLine(\"€\");", 0, hmrpc.ErrUnencodableString},
	} {
		opts := []Option{}
		if c.limit > 0 {
			opts = append(opts, WithResponseLimit(c.limit))
		}
		cl, _ := NewClient(server(t, c.status, c.body, nil), opts...)
		_, err := cl.Run(ctx, c.script)
		if !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want %v", c.name, err, c.want)
		}
		if cc, ok := hmrpc.ErrorContext(err); !ok || cc.Protocol != hmrpc.ReGa || cc.Method != Path {
			t.Errorf("%s: context %+v %v", c.name, cc, ok)
		}
	}
}

func TestRunFailsWithoutConnectionAndMarker(t *testing.T) {
	t.Parallel()
	c, _ := NewClient("http://127.0.0.1:1")
	if _, err := c.Run(context.Background(), ""); !errors.Is(err, hmrpc.ErrNoConnection) {
		t.Errorf("err = %v, want ErrNoConnection", err)
	}
	c.marker = func() (string, error) { return "", errors.New("no entropy") }
	if _, err := c.Run(context.Background(), ""); err == nil || !strings.Contains(err.Error(), "no entropy") {
		t.Errorf("err = %v", err)
	}
}

func TestParseRejectsBrokenTrailers(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		"<xml><exec>/tclrega.exe</exec><sessionId></sessionId>",
		"<xml><exec>/tclrega.exe</exec><other></other><httpUserAgent></httpUserAgent></xml>",
		"<xml><exec>/tclrega.exe</exec><sessionId></sessionId><httpUserAgent></httpUserAgent>x</xml>",
		"<xml><exec>/tclrega.exe</exec><sessionId></sessionId><httpUserAgent></httpUserAgent><a>1</xml>",
		"<xml><exec>/tclrega.exe</exec><sessionId></sessionId><httpUserAgent></httpUserAgent><>1</></xml>",
		"<xml><exec>/tclrega.exe</exec><sessionId></sessionId><httpUserAgent></httpUserAgent><a",
	} {
		if _, err := Parse([]byte(raw)); !errors.Is(err, hmrpc.ErrMalformed) {
			t.Errorf("Parse(%q) = %v, want ErrMalformed", raw, err)
		}
	}
}

func TestResultLookup(t *testing.T) {
	t.Parallel()
	r := &Result{Vars: []Var{{"a", "1"}}}
	if v, ok := r.Lookup("a"); !ok || v != "1" {
		t.Error("Lookup(a)")
	}
	if _, ok := r.Lookup("b"); ok {
		t.Error("Lookup(b) found")
	}
}

type countObserver struct{ start, end int }

func (o *countObserver) Start(context.Context, hmrpc.Context) hmrpc.Span { o.start++; return nil }
func (o *countObserver) End(hmrpc.Span, hmrpc.Result)                    { o.end++ }

func TestRunIsObserved(t *testing.T) {
	t.Parallel()
	obs := &countObserver{}
	c, _ := NewClient(server(t, 200, trailer+"</xml>", nil), WithObserver(obs))
	_, _ = c.Run(context.Background(), "")
	if obs.start != 1 || obs.end != 1 {
		t.Errorf("observer %+v", obs)
	}
}

func TestParseErrorsStayShort(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("a", 1<<20)
	for _, raw := range []string{
		"<xml><exec>x</exec><" + long + "></" + long + "></xml>",
		trailer + "<" + long + ">1</xml>",
	} {
		if _, err := Parse([]byte(raw)); !errors.Is(err, hmrpc.ErrMalformed) || len(err.Error()) > 1024 {
			t.Errorf("error of %d bytes", len(err.Error()))
		}
	}
}
