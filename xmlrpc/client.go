// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/httpx"
	"sukramj.dev/go-hmrpc/internal/sendtrack"
	"sukramj.dev/go-hmrpc/value"
)

// DefaultTimeout bounds one call of a client built without [WithHTTPClient].
// A context deadline still applies on top.
const DefaultTimeout = 60 * time.Second

// Client is an XML-RPC client for one endpoint, typically one interface
// process of a CCU ("http://ccu:2010/" for HmIP-RF). It implements
// [hmrpc.Caller] and is safe for concurrent use.
type Client struct {
	url      string
	host     string
	iface    string
	user     string
	pass     string
	hc       *http.Client
	observer hmrpc.Observer
	limit    int64
	refs     bool
}

// Option configures a [Client].
type Option func(*Client)

// WithHTTPClient sets the HTTP client, and with it TLS, proxy and timeout
// settings. The default is a client with [DefaultTimeout] and a
// transport of its own, cloned from the standard one.
//
// The default takes a proxy from the environment (HTTP_PROXY, HTTPS_PROXY,
// NO_PROXY), and over plain HTTP that proxy sees the credentials. An hc whose
// Transport has no Proxy uses none.
//
// No redirect is followed unless hc has a CheckRedirect of its own: the call
// fails with the error of the HTTP status.
func WithHTTPClient(hc *http.Client) Option { return func(c *Client) { c.hc = hc } }

// WithBasicAuth sends HTTP Basic credentials with every call. A CCU with
// authentication enabled on its XML-RPC ports requires them.
func WithBasicAuth(user, pass string) Option {
	return func(c *Client) { c.user, c.pass = user, pass }
}

// WithInterface names the interface process the client talks to ("HmIP-RF",
// "BidCos-RF", …). It appears in errors and observer calls.
func WithInterface(name string) Option { return func(c *Client) { c.iface = name } }

// WithCharacterReferences makes the client write a rune outside ISO-8859-1
// as an XML numeric character reference (&#8364;) instead of refusing the
// call with [hmrpc.ErrUnencodableString]. For a peer that reads the
// references back, such as a test receiver; the CCU's interface processes
// store strings as ISO-8859-1, so the default stays the refusal.
func WithCharacterReferences() Option { return func(c *Client) { c.refs = true } }

// WithObserver sets the [hmrpc.Observer] that sees every call.
func WithObserver(o hmrpc.Observer) Option { return func(c *Client) { c.observer = o } }

// WithResponseLimit bounds the response body in bytes; a larger response
// fails with [hmrpc.ErrClientException]. The default is
// [DefaultResponseLimit].
func WithResponseLimit(n int64) Option { return func(c *Client) { c.limit = n } }

// NewClient returns a client for the endpoint rawURL.
func NewClient(rawURL string, opts ...Option) (*Client, error) {
	u, err := httpx.ParseEndpoint(rawURL)
	if err != nil {
		return nil, fmt.Errorf("xmlrpc: %w", err)
	}
	c := &Client{
		url:      rawURL,
		host:     u.Host,
		hc:       &http.Client{Timeout: DefaultTimeout, Transport: httpx.OwnTransport()},
		observer: hmrpc.NopObserver{},
		limit:    DefaultResponseLimit,
	}
	for _, o := range opts {
		o(c)
	}
	if c.hc == nil {
		return nil, errors.New("xmlrpc: WithHTTPClient(nil)")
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

// Call implements [hmrpc.Caller]. A fault answer is returned as a
// [*hmrpc.Fault]; every error is wrapped in a [*hmrpc.ContextError].
func (c *Client) Call(ctx context.Context, method string, params ...value.Value) (value.Value, error) {
	call := hmrpc.Context{Protocol: hmrpc.XMLRPC, Method: method, Host: c.host, Interface: c.iface}
	span := c.observer.Start(ctx, call)
	start := time.Now()
	v, err := c.call(ctx, method, params)
	err = hmrpc.WithContext(err, call)
	c.observer.End(span, hmrpc.Result{Duration: time.Since(start), Err: err})
	return v, err
}

func (c *Client) call(ctx context.Context, method string, params []value.Value) (value.Value, error) {
	var body bytes.Buffer
	if err := encodeCall(&body, &MethodCall{Method: method, Params: params}, c.refs); err != nil {
		return nil, fmt.Errorf("encode call: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(body.Bytes()))
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "text/xml; charset=ISO-8859-1")
	req.Header.Set("Accept", "text/xml")
	req.Header.Set("Content-Length", strconv.Itoa(body.Len()))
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
	mr, err := DecodeResponse(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}
	if mr.Fault != nil {
		return nil, mr.Fault
	}
	if len(mr.Params) == 0 {
		return value.Nil{}, nil
	}
	return mr.Params[0], nil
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
