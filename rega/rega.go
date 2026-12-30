// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package rega runs ReGa scripts through the CCU's /tclrega.exe endpoint
// (port 8181, TLS 48181), which needs HTTP Basic credentials where the CCU
// enforces authentication and no JSON-RPC session.
//
// The endpoint answers a script it was allowed to run with HTTP 200, whether
// or not the script succeeded: the script's output,
// then an <xml> trailer that lists every top-level variable with its final
// value. A script ReGa cannot parse and a script that stops at a runtime
// error both look like ordinary answers. [Client.Run] tells them apart by
// appending an assignment of a fresh boolean marker: ReGa reports it
// absent when the script was not parsed, false when the script stopped
// before its end, and true when it ran through. docs/rega.md lists the
// captured answers each of these facts rests on.
package rega

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/clip"
	"sukramj.dev/go-hmrpc/internal/httpx"
	"sukramj.dev/go-hmrpc/internal/latin1"
	"sukramj.dev/go-hmrpc/internal/sendtrack"
)

// DefaultTimeout bounds one script run of a client built without
// [WithHTTPClient].
const DefaultTimeout = 60 * time.Second

// DefaultResponseLimit bounds the answer of one script run, in bytes.
const DefaultResponseLimit int64 = 16 << 20

// Path is the endpoint's path on the ReGa script port.
const Path = "/tclrega.exe"

var (
	// ErrSyntax reports a script ReGa did not run because it could not
	// parse it. The answer carries no output and no variables.
	ErrSyntax = errors.New("rega: script not run: ReGa could not parse it")
	// ErrAborted reports a script that stopped before its end, as ReGa
	// does at a runtime error. The [Result] returned with it holds what
	// the script wrote and set until then.
	ErrAborted = errors.New("rega: script stopped before its end")
)

// Client runs scripts on one CCU. It is safe for concurrent use.
type Client struct {
	url, host  string
	user, pass string
	hc         *http.Client
	observer   hmrpc.Observer
	limit      int64
	marker     func() (string, error)
}

// Option configures a [Client].
type Option func(*Client)

// WithHTTPClient sets the HTTP client, for TLS, proxies and timeouts. The
// default is a client with [DefaultTimeout] and a transport of its own.
//
// The default takes a proxy from the environment (HTTP_PROXY, HTTPS_PROXY,
// NO_PROXY), and over plain HTTP that proxy sees the credentials. An hc whose
// Transport has no Proxy uses none.
//
// No redirect is followed unless hc has a CheckRedirect of its own: the call
// fails with the error of the HTTP status.
func WithHTTPClient(hc *http.Client) Option { return func(c *Client) { c.hc = hc } }

// WithBasicAuth sends HTTP Basic credentials with every run. A CCU with
// authentication enabled answers a run without them with HTTP 401.
func WithBasicAuth(user, pass string) Option {
	return func(c *Client) { c.user, c.pass = user, pass }
}

// WithObserver sets the [hmrpc.Observer] that sees every run.
func WithObserver(o hmrpc.Observer) Option { return func(c *Client) { c.observer = o } }

// WithResponseLimit bounds the answer in bytes; a larger answer fails with
// [hmrpc.ErrClientException]. The default is [DefaultResponseLimit].
func WithResponseLimit(n int64) Option { return func(c *Client) { c.limit = n } }

// NewClient returns a client for the script port at rawURL, such as
// "http://ccu:8181" or "https://ccu:48181". An empty path or "/" becomes
// [Path]; any other path is used as given.
func NewClient(rawURL string, opts ...Option) (*Client, error) {
	u, err := httpx.ParseEndpoint(rawURL)
	if err != nil {
		return nil, fmt.Errorf("rega: %w", err)
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = Path
	}
	c := &Client{
		url:      u.String(),
		host:     u.Host,
		hc:       &http.Client{Timeout: DefaultTimeout, Transport: httpx.OwnTransport()},
		observer: hmrpc.NopObserver{},
		limit:    DefaultResponseLimit,
		marker:   newMarker,
	}
	for _, o := range opts {
		o(c)
	}
	if c.hc == nil {
		return nil, errors.New("rega: WithHTTPClient(nil)")
	}
	c.hc = httpx.WithoutRedirects(c.hc)
	if c.observer == nil {
		c.observer = hmrpc.NopObserver{}
	}
	if c.limit <= 0 {
		c.limit = DefaultResponseLimit
	}
	return c, nil
}

// newMarker returns a variable name no script is expected to use.
func newMarker() (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "hmrpc_done_" + hex.EncodeToString(b), nil
}

// Result is the answer to one script run.
type Result struct {
	// Output is what the script wrote, decoded from ISO-8859-1. WriteLine
	// ends a line with "\r\n".
	Output string
	// Vars are the script's top-level variables with their final values,
	// in the order ReGa lists them. A variable declared but never reached
	// is listed with ReGa's default ("null", or "false" for a boolean).
	Vars []Var
}

// Var is one top-level variable of a script.
type Var struct {
	Name  string
	Value string
}

// Lookup returns the value of the variable name.
func (r *Result) Lookup(name string) (string, bool) {
	for _, v := range r.Vars {
		if v.Name == name {
			return v.Value, true
		}
	}
	return "", false
}

// Run runs script and returns its output and variables. A script ReGa
// could not parse fails with [ErrSyntax]; a script that stopped before its
// end fails with [ErrAborted] and still returns its [Result]. Every error
// is wrapped in a [*hmrpc.ContextError].
//
// A script may write, so a reply lost after the request was sent fails with
// [hmrpc.ErrReplyLost] and is not resent.
func (c *Client) Run(ctx context.Context, script string) (*Result, error) {
	call := hmrpc.Context{Protocol: hmrpc.ReGa, Method: Path, Host: c.host}
	span := c.observer.Start(ctx, call)
	start := time.Now()
	res, err := c.run(ctx, script)
	err = hmrpc.WithContext(err, call)
	c.observer.End(span, hmrpc.Result{Duration: time.Since(start), Err: err})
	return res, err
}

func (c *Client) run(ctx context.Context, script string) (*Result, error) {
	body, err := latin1.Encode(script)
	if err != nil {
		return nil, err
	}
	marker, err := c.marker()
	if err != nil {
		return nil, fmt.Errorf("completion marker: %w", err)
	}
	// The newline ends a trailing "!" comment, the lone ";" ends a last
	// statement written without one, and the marker assignment is the
	// script's last statement.
	body = append(body, "\n;\nboolean "+marker+" = true;"...)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Length", strconv.Itoa(len(body)))
	if c.user != "" {
		req.SetBasicAuth(c.user, c.pass)
	}
	var sent sendtrack.Tracker
	resp, err := c.hc.Do(sent.Trace(req))
	if err != nil {
		return nil, sent.Err(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if err := checkStatus(resp.StatusCode); err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, c.limit+1))
	if err != nil {
		return nil, sent.Err(fmt.Errorf("read response: %w", err))
	}
	if int64(len(raw)) > c.limit {
		return nil, fmt.Errorf("response exceeds %d bytes: %w", c.limit, hmrpc.ErrClientException)
	}
	res, err := Parse(raw)
	if err != nil {
		return nil, err
	}
	done, ok := res.Lookup(marker)
	res.Vars = withoutVar(res.Vars, marker)
	switch {
	case !ok:
		return res, ErrSyntax
	case done != "true":
		return res, ErrAborted
	}
	return res, nil
}

func withoutVar(vs []Var, name string) []Var {
	out := vs[:0]
	for _, v := range vs {
		if v.Name != name {
			out = append(out, v)
		}
	}
	return out
}

func checkStatus(code int) error {
	switch {
	case code >= 200 && code < 300:
		return nil
	case code == http.StatusUnauthorized || code == http.StatusForbidden:
		return fmt.Errorf("http %d: %w", code, hmrpc.ErrAuthFailure)
	case code >= 500:
		return fmt.Errorf("http %d: %w", code, hmrpc.ErrInternalBackendException)
	default:
		return fmt.Errorf("http %d %s: %w", code, strings.ToLower(http.StatusText(code)), hmrpc.ErrClientException)
	}
}

// trailerStart opens the trailer: the endpoint's own entries come first,
// then the script's variables.
var trailerStart = []byte("<xml><exec>")

// meta are the trailer's leading entries, which describe the request, not
// the script.
var meta = []string{"exec", "sessionId", "httpUserAgent"}

// Parse splits an answer of /tclrega.exe into the script's output and its
// variables. The trailer is the last "<xml><exec>" in the answer: a script
// may write that text itself, but the endpoint appends its trailer after
// everything the script wrote. A value is XML-escaped in the trailer and
// unescaped here. An answer without a trailer fails with
// [hmrpc.ErrMalformed].
func Parse(raw []byte) (*Result, error) {
	i := bytes.LastIndex(raw, trailerStart)
	if i < 0 {
		return nil, fmt.Errorf("rega: answer has no <xml> trailer: %w", hmrpc.ErrMalformed)
	}
	res := &Result{Output: latin1.Decode(raw[:i])}
	rest := latin1.Decode(raw[i+len("<xml>"):])
	for n := 0; ; n++ {
		if strings.HasPrefix(rest, "</xml>") {
			return res, nil
		}
		name, val, tail, err := element(rest)
		if err != nil {
			return nil, err
		}
		rest = tail
		if n < len(meta) {
			if name != meta[n] {
				return nil, fmt.Errorf("rega: trailer entry %d is <%s>, want <%s>: %w", n, clip.Name(name), meta[n], hmrpc.ErrMalformed)
			}
			continue
		}
		res.Vars = append(res.Vars, Var{Name: name, Value: html.UnescapeString(val)})
	}
}

// element reads "<name>value</name>" from the start of s.
func element(s string) (name, val, rest string, err error) {
	if !strings.HasPrefix(s, "<") {
		return "", "", "", fmt.Errorf("rega: trailer: want an element at %.20q: %w", s, hmrpc.ErrMalformed)
	}
	end := strings.IndexByte(s, '>')
	if end < 2 {
		return "", "", "", fmt.Errorf("rega: trailer: unterminated tag at %.20q: %w", s, hmrpc.ErrMalformed)
	}
	name = s[1:end]
	closeTag := "</" + name + ">"
	j := strings.Index(s[end+1:], closeTag)
	if j < 0 {
		return "", "", "", fmt.Errorf("rega: trailer: <%s> is not closed: %w", clip.Name(name), hmrpc.ErrMalformed)
	}
	return name, s[end+1 : end+1+j], s[end+1+j+len(closeTag):], nil
}
