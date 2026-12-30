// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// builtClient is the HTTP client New builds without Config.HTTPClient.
func builtClient(t *testing.T, cfg *tls.Config) *http.Client {
	t.Helper()
	c, err := New(Config{
		Name: "c", Host: "ccu", TLS: cfg, Receiver: newReceiver(t), Handler: callback.Unimplemented{},
		Interfaces: []Interface{{Name: "HmIP-RF"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c.hc
}

// TestBuiltHTTPClientBoundsACall: a call without a deadline must not hold its
// write permit for as long as a silent process keeps the connection open.
func TestBuiltHTTPClientBoundsACall(t *testing.T) {
	if got := builtClient(t, nil).Timeout; got != xmlrpc.DefaultTimeout {
		t.Fatalf("Timeout = %s, want %s", got, xmlrpc.DefaultTimeout)
	}

	hang := make(chan struct{})
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if calls.Add(1) == 1 {
			<-hang
			return
		}
		_, _ = io.WriteString(w, `<methodResponse><params><param><value></value></param></params></methodResponse>`)
	}))
	defer srv.Close()
	defer close(hang)
	c, err := New(Config{
		Name: "c", Host: "ccu", Receiver: newReceiver(t), Handler: callback.Unimplemented{},
		Interfaces: []Interface{{Name: "HmIP-RF", URL: srv.URL}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	c.hc.Timeout = 50 * time.Millisecond
	ic, _ := c.find("HmIP-RF")
	ic.mu.Lock()
	ic.callable = true
	ic.mu.Unlock()
	p, _ := c.Caller("HmIP-RF")
	if _, err := p.Call(context.Background(), "setValue"); !errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatalf("hanging call: %v, want ErrReplyLost", err)
	}
	if _, err := p.Call(context.Background(), "setValue"); err != nil {
		t.Fatalf("next write: %v", err)
	}
}

// TestBuiltHTTPClientStaysOnTheHost: a redirect may only lead to the same
// server, or from http to https on the same host, which is what a CCU with its
// HTTPS redirect switched on answers.
func TestBuiltHTTPClientStaysOnTheHost(t *testing.T) {
	var target atomic.Value
	var status atomic.Int64
	status.Store(http.StatusTemporaryRedirect)
	var hits atomic.Int64
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/moved" {
			hits.Add(1)
			return
		}
		http.Redirect(w, r, target.Load().(string)+"/moved", int(status.Load()))
	})
	plain, other, secure := httptest.NewServer(h), httptest.NewServer(h), httptest.NewTLSServer(h)
	defer plain.Close()
	defer other.Close()
	defer secure.Close()
	pool := x509.NewCertPool()
	pool.AddCert(secure.Certificate())
	hc := builtClient(t, &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})

	for _, tc := range []struct {
		name, from, to string
		follow         bool
	}{
		{"same server", plain.URL, plain.URL, true},
		{"http to https", plain.URL, secure.URL, true},
		{"https to http", secure.URL, plain.URL, false},
		{"another port", plain.URL, other.URL, false},
		{"another host", plain.URL, strings.Replace(plain.URL, "127.0.0.1", "localhost", 1), false},
		{"another host over https", plain.URL, strings.Replace(secure.URL, "127.0.0.1", "localhost", 1), false},
	} {
		hits.Store(0)
		target.Store(tc.to)
		x, err := xmlrpc.NewClient(tc.from+"/", xmlrpc.WithHTTPClient(hc))
		if err != nil {
			t.Fatal(err)
		}
		_, err = x.Call(context.Background(), "init")
		if followed := hits.Load() == 1; followed != tc.follow {
			t.Errorf("%s: followed = %v, want %v (%v)", tc.name, followed, tc.follow, err)
		}
		// The refused redirect is the server's answer, not a lost reply.
		if !tc.follow && (!errors.Is(err, hmrpc.ErrClientException) || !strings.Contains(err.Error(), "307")) {
			t.Errorf("%s: err = %v, want the HTTP 307", tc.name, err)
		}
	}

	// After a 301 the readiness probe, a GET, goes on; a call would lose its
	// body.
	status.Store(http.StatusMovedPermanently)
	target.Store(secure.URL)
	hits.Store(0)
	x, err := xmlrpc.NewClient(plain.URL+"/", xmlrpc.WithHTTPClient(hc))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := x.Call(context.Background(), "init"); !strings.Contains(err.Error(), "301") || hits.Load() != 0 {
		t.Errorf("call answered with a 301: %v, followed %d times", err, hits.Load())
	}
	resp, err := hc.Get(plain.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || hits.Load() != 1 {
		t.Errorf("probe answered with a 301: status %d, followed %d times", resp.StatusCode, hits.Load())
	}

	// A server that redirects to itself for ever is given up.
	var loops atomic.Int64
	loop := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		loops.Add(1)
		http.Redirect(w, r, "/", http.StatusTemporaryRedirect)
	}))
	defer loop.Close()
	resp, err = hc.Get(loop.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if n := loops.Load(); n != maxRedirects {
		t.Errorf("%d requests in a redirect loop, want %d", n, maxRedirects)
	}
}

// TestPlainURLWithCredentialsAndTLSIsLogged: the URL wins over TLS, so the
// credentials cross the network readable; the log says for which interface.
func TestPlainURLWithCredentialsAndTLSIsLogged(t *testing.T) {
	const text = "credentials are sent over plain HTTP"
	for _, tc := range []struct {
		name string
		tls  *tls.Config
		cred *Credentials
		url  string
		want bool
	}{
		{"plain URL", &tls.Config{MinVersion: tls.VersionTLS12}, &Credentials{Username: "u", Password: "hidden"}, "HTTP://ccu:2010/", true},
		{"https URL", &tls.Config{MinVersion: tls.VersionTLS12}, &Credentials{Username: "u", Password: "hidden"}, "https://ccu:42010/", false},
		{"default URL", &tls.Config{MinVersion: tls.VersionTLS12}, &Credentials{Username: "u", Password: "hidden"}, "", false},
		{"no TLS", nil, &Credentials{Username: "u", Password: "hidden"}, "http://ccu:2010/", false},
		{"no credentials", &tls.Config{MinVersion: tls.VersionTLS12}, nil, "http://ccu:2010/", false},
	} {
		var buf bytes.Buffer
		c, err := New(Config{
			Name: "c", Host: "ccu", TLS: tc.tls, Credentials: tc.cred, Receiver: newReceiver(t), Handler: callback.Unimplemented{},
			Interfaces: []Interface{{Name: "HmIP-RF", URL: tc.url}}, Logger: slog.New(slog.NewTextHandler(&buf, nil)),
		})
		if err != nil {
			t.Fatal(err)
		}
		_ = c.Close()
		out := buf.String()
		if got := strings.Contains(out, text) && strings.Contains(out, "HmIP-RF"); got != tc.want {
			t.Errorf("%s: logged = %v, want %v: %s", tc.name, got, tc.want, out)
		}
		if strings.Contains(out, "hidden") {
			t.Errorf("%s: the log shows the password", tc.name)
		}
	}
}
