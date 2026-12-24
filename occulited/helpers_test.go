// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/occulited"
)

const (
	waitMsg       = 5 * time.Second
	switchChannel = "VCU0000321:1"
	bidcosRF      = "BidCos-RF"
	hmipRF        = "HmIP-RF"
	testToken     = "olt_0123456789abcdef0123456789abcdef"
)

func newClient(t *testing.T, baseURL, token string) *occulited.Client {
	t.Helper()
	c, err := occulited.New(occulited.Config{BaseURL: baseURL, Token: token})
	if err != nil {
		t.Fatalf("occulited.New: %v", err)
	}
	return c
}

// fastBackoff keeps reconnects inside a test's patience.
func fastBackoff() occulited.Backoff {
	return occulited.Backoff{
		Initial: 20 * time.Millisecond, Max: 100 * time.Millisecond, Jitter: 0.01,
		Unauthorized: 50 * time.Millisecond, TooManyStreams: 50 * time.Millisecond, Starting: 50 * time.Millisecond,
	}
}

// seen is what a recording server saw of one request.
type seen struct {
	method, path, query, auth, length, contentType, ifMatch, body string
}

// box is a scripted stand-in for the box's request/answer API: every
// request is recorded, and the handler for "METHOD /path" answers it.
type box struct {
	srv      *httptest.Server
	mu       sync.Mutex
	got      []seen
	handlers map[string]http.HandlerFunc
}

func newBox(t *testing.T, handlers map[string]http.HandlerFunc) *box {
	t.Helper()
	if handlers == nil {
		handlers = map[string]http.HandlerFunc{}
	}
	b := &box{handlers: handlers}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		// The handler reads the body again.
		r.Body = io.NopCloser(bytes.NewReader(raw))
		b.mu.Lock()
		b.got = append(b.got, seen{
			method: r.Method, path: r.URL.EscapedPath(), query: r.URL.RawQuery, auth: r.Header.Get("Authorization"),
			length: r.Header.Get("Content-Length"), contentType: r.Header.Get("Content-Type"),
			ifMatch: r.Header.Get("If-Match"), body: string(raw),
		})
		h := b.handlers[r.Method+" "+r.URL.EscapedPath()]
		b.mu.Unlock()
		if h == nil {
			writeJSON(w, http.StatusNotFound, `{"error":"not-found","message":"no route"}`)
			return
		}
		h(w, r)
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func (b *box) URL() string { return b.srv.URL }

// handle installs (or replaces) the handler for "METHOD /path".
func (b *box) handle(key string, h http.HandlerFunc) {
	b.mu.Lock()
	b.handlers[key] = h
	b.mu.Unlock()
}

// requests returns what the box saw, in order.
func (b *box) requests() []seen {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]seen(nil), b.got...)
}

// last returns the last request the box saw.
func (b *box) last(t *testing.T) seen {
	t.Helper()
	got := b.requests()
	if len(got) == 0 {
		t.Fatal("the box saw no request")
	}
	return got[len(got)-1]
}

// writeJSON answers status with a JSON body.
func writeJSON(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// answer returns a handler that always answers status and body.
func answer(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, status, body) }
}

// mustJSON renders v for a scripted answer. v is any because it is
// json.Marshal's own parameter.
func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// sseConn is one accepted event-stream connection of an [sseBox]: the
// test writes raw stream text to it and ends it.
type sseConn struct {
	req    *http.Request
	writes chan string
	end    chan struct{}
	once   sync.Once
}

// send writes raw event-stream text to the client.
func (c *sseConn) send(t *testing.T, text string) {
	t.Helper()
	select {
	case c.writes <- text:
	case <-time.After(waitMsg):
		t.Fatal("the stream connection did not take the write")
	}
}

// close ends the connection from the server side.
func (c *sseConn) close() { c.once.Do(func() { close(c.end) }) }

// sseBox serves an event stream: every connection is handed to the test
// through accept, after the 200 and its headers went out.
type sseBox struct {
	srv   *httptest.Server
	conns chan *sseConn
	// refuse, when set, answers a connection instead of streaming.
	mu     sync.Mutex
	refuse func(w http.ResponseWriter, r *http.Request) bool
}

func newSSEBox(t *testing.T) *sseBox {
	t.Helper()
	b := &sseBox{conns: make(chan *sseConn, 16)}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		refuse := b.refuse
		b.mu.Unlock()
		if refuse != nil && refuse(w, r) {
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		c := &sseConn{req: r, writes: make(chan string), end: make(chan struct{})}
		b.conns <- c
		for {
			select {
			case s := <-c.writes:
				_, _ = io.WriteString(w, s)
				w.(http.Flusher).Flush()
			case <-c.end:
				return
			case <-r.Context().Done():
				return
			}
		}
	}))
	t.Cleanup(func() {
		b.srv.CloseClientConnections()
		b.srv.Close()
	})
	return b
}

func (b *sseBox) URL() string { return b.srv.URL }

// setRefuse installs (or, with nil, removes) a refusing answer.
func (b *sseBox) setRefuse(f func(w http.ResponseWriter, r *http.Request) bool) {
	b.mu.Lock()
	b.refuse = f
	b.mu.Unlock()
}

// accept waits for the client's next connection.
func (b *sseBox) accept(t *testing.T) *sseConn {
	t.Helper()
	select {
	case c := <-b.conns:
		t.Cleanup(c.close)
		return c
	case <-time.After(waitMsg):
		t.Fatal("the client did not connect in time")
		return nil
	}
}
