// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

package jsonrpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"sync"
	"time"
	"unicode/utf8"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/clip"
	"sukramj.dev/go-hmrpc/internal/httpx"
	"sukramj.dev/go-hmrpc/internal/latin1"
	"sukramj.dev/go-hmrpc/internal/sendtrack"
)

// DefaultMaxConcurrent caps in-flight requests on a single JSON-RPC client,
// so one client cannot load the CCU's web server with parallel work. How many
// it stands is not measured; [WithMaxConcurrent] changes the bound.
const DefaultMaxConcurrent = 3

// DefaultTimeout bounds one request of the client used when no
// [WithHTTPClient] is given. It holds beside the deadline of the caller's ctx,
// for a [LongPoll] call too.
const DefaultTimeout = 30 * time.Second

// sessionParamKey is the parameter that carries the session.
const sessionParamKey = "_session_id_"

// config holds what the options set.
type config struct {
	endpoint      string
	username      string
	password      string
	httpClient    *http.Client
	maxConcurrent int
	logger        *slog.Logger
	observer      hmrpc.Observer
	host          string
	responseLimit int64
}

// Option configures a [Client].
type Option func(*config)

// WithCredentials makes the client log in with Session.login and carry the
// session on every call. Without credentials, calls go out without a session:
// the CCU then serves the methods of [LevelNone] and answers any other with
// [CodeInternalError] (OpenCCU-Base www/api/homematic.cgi:108-117).
func WithCredentials(username, password string) Option {
	return func(c *config) { c.username, c.password = username, password }
}

// WithHTTPClient sets the HTTP client, and with it TLS, proxy and timeout
// settings. The default has a [DefaultTimeout] timeout.
//
// The default uses no proxy, whatever the environment names (HTTP_PROXY): over
// plain HTTP a proxy sees the credentials. An hc whose Transport has a Proxy
// uses that.
//
// No redirect is followed unless hc has a CheckRedirect of its own: the call
// fails with the error of the HTTP status.
func WithHTTPClient(hc *http.Client) Option { return func(c *config) { c.httpClient = hc } }

// WithMaxConcurrent bounds the calls in flight on this client. The default is
// [DefaultMaxConcurrent].
func WithMaxConcurrent(n int) Option { return func(c *config) { c.maxConcurrent = n } }

// WithLogger sets the logger for session events (login, renewal, rejected
// credentials). The default discards everything.
func WithLogger(l *slog.Logger) Option { return func(c *config) { c.logger = l } }

// WithObserver sets the [hmrpc.Observer] that sees every call.
func WithObserver(o hmrpc.Observer) Option { return func(c *config) { c.observer = o } }

// WithHost overrides the host named in errors and observer calls; the
// default is the endpoint's host.
func WithHost(host string) Option { return func(c *config) { c.host = host } }

// WithResponseLimit bounds the response body in bytes. The default is
// [DefaultResponseLimit].
func WithResponseLimit(n int64) Option { return func(c *config) { c.responseLimit = n } }

// DefaultResponseLimit bounds a response body, guarding against an
// oversized or hostile body exhausting memory. It sits far above the
// XML-RPC limit because the bulk calls (Device.listAllDetail, a bulk-value
// ReGa script) answer for every device in one response, whose size grows with
// the installation. An exceptionally large one can raise it with [WithResponseLimit],
// and one call can have a limit of its own with [LimitResponse]. The bound is on
// the body: the decoded answer takes several times as much, by the shape of its
// JSON and the type it is decoded into. The captured Device.listAllDetail
// (hmrpctest/golden/jsonrpc/api) is 432 KiB; no capture shows how large the
// answer of a large installation is.
const DefaultResponseLimit = 128 * 1024 * 1024

// loginBackoffMultiplier is the exponential factor applied after each failed
// login attempt.
const loginBackoffMultiplier = 2.0

// loginMaxFailedAttempts is the count of consecutive rejected logins past
// which the rejection is logged at error level. The client never gives up:
// the backoff, which grows to one attempt per [loginMaxBackoff], is what
// protects the CCU.
const loginMaxFailedAttempts = 10

// loginBaseBackoff is the initial backoff duration applied after the
// first failed login. Doubles on each subsequent failure up to
// loginMaxBackoff.
const loginBaseBackoff = 1 * time.Second

// loginMaxBackoff is the upper bound for the exponential backoff applied
// between failed login attempts.
const loginMaxBackoff = 60 * time.Second

// jsonSessionAge is the freshness window for session renewal. If the session
// was opened or renewed within this time, Renew skips the HTTP round-trip.
const jsonSessionAge = 90 * time.Second

// staleLogoutTimeout bounds the best-effort Session.logout the client issues
// for a session it is about to abandon.
const staleLogoutTimeout = 5 * time.Second

// jsonRPCAuthRequiredCode and jsonRPCSessionExpiredCode are accepted for
// "no session presented" and "session no longer valid" from a backend that
// does not use the CCU's own code 400. JSON-RPC 2.0 leaves their meaning to the
// server (-32000 to -32099). Without treating these the same as
// CodeAccessDenied, a backend that signals expiry this way never
// re-logs-in: it keeps sending the dead session id until the client's own
// freshness window elapses, failing every call on it in the meantime.
const (
	jsonRPCAuthRequiredCode   = -32001
	jsonRPCSessionExpiredCode = -32002
)

// isStaleSessionCode reports whether code is one of the JSON-RPC error
// codes that mean "the session on this connection is no longer usable" —
// as opposed to a permanent, non-session rejection. Every code in this
// family is handled identically: re-login once and retry the call.
func isStaleSessionCode(code int) bool {
	switch code {
	case CodeAccessDenied, jsonRPCAuthRequiredCode, jsonRPCSessionExpiredCode:
		return true
	default:
		return false
	}
}

// ctxMutex is a mutex a caller waits for no longer than its context lives: its
// holder may be waiting for the CCU. A free mutex is taken whatever the state of
// the context.
type ctxMutex chan struct{}

func newCtxMutex() ctxMutex { return make(ctxMutex, 1) }

func (m ctxMutex) lock(ctx context.Context) error {
	select {
	case m <- struct{}{}:
		return nil
	default:
	}
	select {
	case m <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m ctxMutex) unlock() { <-m }

// Client is a CCU JSON-RPC client. Safe for concurrent use.
type Client struct {
	cfg        config
	httpClient *http.Client
	sem        chan struct{}
	logger     *slog.Logger
	observer   hmrpc.Observer
	host       string
	limit      int64 // max response body bytes; from cfg.responseLimit

	mu                 sync.Mutex
	sessionID          string    // empty when logged out
	lastSessionRefresh time.Time // last login or renewal

	// sessionLoginMu serializes the login/renew decision so a cold-start
	// burst of concurrent callers does not race into multiple parallel
	// Session.login calls — each would open a separate CCU session at once
	// and trip the CCU's "too many sessions" limit. It guards only the
	// establish-a-session critical section; ordinary field access stays on
	// mu. Lock order is always sessionLoginMu → mu, never the reverse.
	// The exported Login, Renew and Logout take it too, or a login running
	// beside them would open a second session or be ended by their logout.
	sessionLoginMu ctxMutex

	// closed is set by Close: no session is opened any more.
	closed bool

	// supportedMethods caches the result of CheckSupportedMethods. nil
	// means "not yet probed"; non-nil is the set of method names the CCU
	// responded with in system.listMethods.
	supportedMethods map[string]bool

	// Login rate-limiting fields.
	failedLoginAttempts int           // consecutive auth failures
	currentBackoff      time.Duration // backoff set by the latest failure; the next one doubles it

	// nextLoginAttempt is the earliest time a new Session.login round-trip
	// may run, per the accumulated backoff. Zero means no backoff is
	// pending. A login returns at once while it lies ahead instead of
	// sleeping, since it runs under sessionLoginMu.
	nextLoginAttempt time.Time
}

// NewClient returns a client for the JSON-RPC endpoint, normally
// "http://ccu/api/homematic.cgi".
func NewClient(endpoint string, opts ...Option) (*Client, error) {
	u, err := httpx.ParseEndpoint(endpoint)
	if err != nil {
		return nil, fmt.Errorf("jsonrpc: %w", err)
	}
	cfg := config{endpoint: endpoint, host: u.Host}
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.httpClient == nil {
		cfg.httpClient = &http.Client{Timeout: DefaultTimeout, Transport: httpx.OwnTransport()}
	}
	if cfg.maxConcurrent <= 0 {
		cfg.maxConcurrent = DefaultMaxConcurrent
	}
	if cfg.logger == nil {
		cfg.logger = slog.New(slog.DiscardHandler)
	}
	if cfg.observer == nil {
		cfg.observer = hmrpc.NopObserver{}
	}
	if cfg.responseLimit <= 0 {
		cfg.responseLimit = DefaultResponseLimit
	}
	return &Client{
		cfg:        cfg,
		httpClient: httpx.WithoutRedirects(cfg.httpClient),
		sem:        make(chan struct{}, cfg.maxConcurrent),
		logger:     cfg.logger,
		observer:   cfg.observer,
		host:       cfg.host,
		limit:      cfg.responseLimit,

		sessionLoginMu: newCtxMutex(),
	}, nil
}

// envelope is the on-the-wire request shape. The CCU reads id, method and
// params and ignores the version (OpenCCU-Base www/api/eq3/jsonrpc.tcl:20-36);
// an answer repeats the id only when the request carried one. The client does
// not match answers by id, so it always sends 0.
type envelope struct {
	JSONRPC string         `json:"jsonrpc"`
	Method  string         `json:"method"`
	Params  map[string]any `json:"params,omitempty"`
	ID      int            `json:"id"`
}

// decodeError returns the error object of the reply raw, nil when it has none.
// The result is checked for syntax and skipped.
func decodeError(raw []byte) (*wireError, error) {
	var reply struct {
		Error *wireError `json:"error"`
	}
	if err := json.Unmarshal(raw, &reply); err != nil {
		return nil, err
	}
	return reply.Error, nil
}

// decodeResult decodes the result of the reply raw into out; a reply without a
// result, or with null, leaves out as it is.
//
// A caller asks for the result only after [decodeError] found no error: the
// error object may stand behind the result, and out must not be written for a
// call that failed. Two passes over raw are what that costs; neither copies
// the result, which can be nearly as large as the response limit.
func decodeResult(raw []byte, out any) error { // out: json.Unmarshal's own parameter.
	reply := struct {
		Result resultInto `json:"result"`
	}{resultInto{out: out}}
	if err := json.Unmarshal(raw, &reply); err != nil {
		return err
	}
	return reply.Result.err
}

// resultInto decodes a JSON value into out while the decoder still holds its
// bytes, where a json.RawMessage would copy them first.
type resultInto struct {
	out any // the caller's pointer, as json.Unmarshal takes it
	err error
}

// UnmarshalJSON implements json.Unmarshaler. It keeps the error of out in r.err,
// so the decoder does not add this envelope's field name to it.
func (r *resultInto) UnmarshalJSON(b []byte) error {
	if !bytes.Equal(b, []byte("null")) {
		r.err = json.Unmarshal(b, r.out)
	}
	return nil
}

type wireError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    string `json:"data,omitempty"`
}

// Call invokes method with params and decodes the JSON result into out
// (if non-nil). Session injection, session upkeep, auth retry, and error
// mapping run here.
//
// Session upkeep is two-layered. Proactively, a Call that finds the session
// older than [jsonSessionAge] renews it first ([Client.loginOrRenew]);
// between calls nothing renews it, so an idle client's session can expire on
// the CCU. Reactively, a session the CCU no longer holds is detected on the
// reply — the CCU
// signals it as HTTP 200 + JSON-RPC error 400 "access denied", not as an
// HTTP auth status — and the client transparently re-logs in and retries
// the call once. A 400 that persists after a fresh login is a genuine
// privilege mismatch and is surfaced as [hmrpc.ErrPermissionDenied].
//
// A reply lost after the request went out ([hmrpc.ErrReplyLost]) — the
// CCU's web server closing a keep-alive connection as the request is
// written — is sent once more when the catalogue marks the method
// [Method.ResendSafe] or the caller passed [RepeatAfterLostReply].
// Everything else, Session.* included, is sent once: the CCU may already
// have executed it. A connection that was never
// established is not a lost reply and is returned as is.
//
// After [Client.Close] it fails with [ErrClosed].
func (c *Client) Call(ctx context.Context, method string, params Params, out any, opts ...CallOption) error {
	if c.isClosed() {
		return c.wrap(method, ErrClosed)
	}
	var o callOptions
	for _, opt := range opts {
		opt(&o)
	}
	if !o.longPoll {
		if err := c.acquire(ctx); err != nil {
			return err
		}
		defer c.release()
	}

	if err := c.loginOrRenew(ctx); err != nil {
		return err
	}

	span := c.observer.Start(ctx, hmrpc.Context{Protocol: hmrpc.JSONRPC, Method: method, Host: c.host, LongPoll: o.longPoll})
	start := time.Now()

	w := wire{hc: c.httpClient, limit: c.limit}
	if o.limit > 0 {
		w.limit = o.limit
	}
	if _, bounded := ctx.Deadline(); o.longPoll && bounded && w.hc.Timeout > 0 {
		// The deadline bounds the wait; the timeout is meant for calls the
		// CCU answers at once.
		poll := *w.hc
		poll.Timeout = 0
		w.hc = &poll
	}
	err := c.roundTrip(ctx, w, method, params, out, true /*allowRetry*/)
	if errors.Is(err, hmrpc.ErrReplyLost) && (o.repeatable || resendSafe(method)) {
		c.logger.Debug("jsonrpc resend after lost reply",
			slog.String("method", method), slog.String("err", err.Error()))
		err = c.roundTrip(ctx, w, method, params, out, true /*allowRetry*/)
	}

	c.observer.End(span, hmrpc.Result{
		Duration: time.Since(start),
		Err:      err,
	})
	return err
}

// CallOption adjusts one [Client.Call].
type CallOption func(*callOptions)

type callOptions struct {
	repeatable bool
	longPoll   bool
	limit      int64 // max response body bytes; 0 is the client's
}

// resendSafe reports whether the catalogue marks method as safe to send
// twice. A method the catalogue does not know is not.
func resendSafe(method string) bool {
	m, ok := Lookup(method)
	return ok && m.ResendSafe
}

// RepeatAfterLostReply marks a call as safe to send again once after its
// reply was lost ([hmrpc.ErrReplyLost]), beyond what the catalogue already
// marks [Method.ResendSafe]: the CCU's web server may close a keep-alive
// connection just as a request is written. It is for a method whose
// effect depends on its arguments — ReGa.runScript runs reading and
// writing scripts alike, so only the caller knows a given script reads.
func RepeatAfterLostReply() CallOption {
	return func(o *callOptions) { o.repeatable = true }
}

// LongPoll marks a call that waits on the CCU by design until something
// happens, such as [Client.PollValueChanges]. It takes none of the client's
// in-flight slots ([WithMaxConcurrent]): the bound protects the CCU from
// parallel work, and a waiting poll holds up no other request there
// (OpenCCU-Base src/webui/www/api, page ValueChange, lines 11-12 at
// 29a8db15), while holding a slot for its whole wait would starve the other calls. The observer sees the call with
// [hmrpc.Context.LongPoll] set, so its duration is not read as latency.
// The wait ends with ctx's deadline. Without one it ends with the HTTP
// client's timeout, [DefaultTimeout] unless [WithHTTPClient] sets another.
func LongPoll() CallOption {
	return func(o *callOptions) { o.longPoll = true }
}

// LimitResponse bounds the response body of one call to n bytes, in place of
// the client's limit ([WithResponseLimit]). A longer answer fails the call with
// [hmrpc.ErrClientException]. A decoded answer takes several times the memory
// of its body, so a caller that knows how large an answer can get says so
// here; the limit may also lie above the client's, for one bulk call. Zero or
// less keeps the client's limit. A login the call needs is not affected.
func LimitResponse(n int64) CallOption {
	return func(o *callOptions) { o.limit = n }
}

// callOnce is [Client.roundTrip] with the client's own HTTP client and
// without the retry, for the session calls. They act on the session named in
// params, which need not be the client's current one, so none is injected.
func (c *Client) callOnce(ctx context.Context, method string, params Params, out any) error {
	return c.roundTrip(ctx, wire{hc: c.httpClient, limit: c.limit, sessionCall: true}, method, params, out, false)
}

// wire is what a round trip goes through: the HTTP client, the bound on the
// response body in bytes, and whether the parameters are sent as they are
// instead of with the client's session.
type wire struct {
	hc          *http.Client
	limit       int64
	sessionCall bool
}

// roundTrip performs one round trip through w. If allowRetry is true and the CCU
// answered with 401/403 or an auth-coded JSON-RPC error, a fresh Login is
// attempted and the call is retried once.
//
// The session the reply is judged against is the one the request actually
// carried (read back from the merged parameters), never the client's
// current session: several callers share one client, so a concurrent
// caller may already have logged in again between send and reply.
// Treating that fresh session as the failed one would invalidate it and
// log it out on the CCU — killing a live session and sending every
// concurrent caller through its own login.
func (c *Client) roundTrip(ctx context.Context, w wire, method string, params Params, out any, allowRetry bool) error {
	merged := params
	if !w.sessionCall {
		merged = c.paramsWithSession(params)
	}

	body, err := json.Marshal(envelope{JSONRPC: "1.1", Method: method, Params: merged})
	if err != nil {
		return c.wrap(method, fmt.Errorf("marshal request: %w", err))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.endpoint, bytes.NewReader(body))
	if err != nil {
		return c.wrap(method, fmt.Errorf("build request: %w", err))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	// The tracker tells a dial that never reached the CCU apart from a
	// reply lost after the call went out; [Client.Call] resends only the
	// latter, and only for a call that is safe to repeat.
	var sent sendtrack.Tracker
	resp, err := w.hc.Do(sent.Trace(req))
	if err != nil {
		return c.wrap(method, sent.Err(err))
	}
	defer func() { _ = resp.Body.Close() }()

	// Bound the read so a spoofed or malfunctioning endpoint cannot stream
	// a multi-gigabyte body into memory; the client timeout bounds time,
	// not bytes.
	raw, err := io.ReadAll(io.LimitReader(resp.Body, min(w.limit, math.MaxInt64-1)+1))
	if err != nil {
		return c.wrap(method, sent.Err(fmt.Errorf("read response: %w", err)))
	}
	if int64(len(raw)) > w.limit {
		return c.wrap(method, fmt.Errorf("response exceeds limit of %d bytes: %w", w.limit, hmrpc.ErrClientException))
	}
	// A body that is not valid UTF-8 is read as ISO-8859-1, the charset of
	// the CCU's own strings; json.Unmarshal would replace each of its high
	// bytes with U+FFFD. The captured answers are all valid UTF-8
	// (hmrpctest/golden/jsonrpc).
	if !utf8.Valid(raw) {
		raw = latin1.DecodeBytes(raw)
	}

	switch resp.StatusCode {
	case http.StatusOK:
		// fall through
	case http.StatusUnauthorized, http.StatusForbidden:
		if allowRetry && c.cfg.username != "" {
			if loginErr := c.reloginLocked(ctx, sessionOf(merged)); loginErr != nil {
				return loginErr
			}
			return c.roundTrip(ctx, w, method, params, out, false)
		}
		c.invalidateStaleSession(sessionOf(merged))
		return c.wrap(method, hmrpc.ErrAuthFailure)
	default:
		if resp.StatusCode >= 500 {
			return c.wrap(method, fmt.Errorf("http %d: %w", resp.StatusCode, hmrpc.ErrInternalBackendException))
		}
		return c.wrap(method, fmt.Errorf("http %d: %w", resp.StatusCode, hmrpc.ErrClientException))
	}

	if len(raw) == 0 {
		return nil
	}
	replyErr, err := decodeError(raw)
	if err != nil {
		return c.wrap(method, fmt.Errorf("decode response: %w", decodeCause(err)))
	}
	if replyErr != nil {
		// The CCU reports an invalid/expired session as HTTP 200 + error
		// code 400 ("access denied") — indistinguishable on the wire from
		// a privilege mismatch; some backends signal the same condition
		// with JSON-RPC codes -32001/-32002 instead. Re-login and retry
		// once for the whole family: an expired session self-heals, a
		// genuine privilege mismatch fails again with the same code on
		// the fresh session and propagates below.
		if isStaleSessionCode(replyErr.Code) && allowRetry && c.cfg.username != "" {
			// Without the login it stays open which of the two it was, so
			// the login's error is the answer: reporting a privilege
			// mismatch would tell the caller that a repeat cannot help.
			if loginErr := c.reloginLocked(ctx, sessionOf(merged)); loginErr != nil {
				return fmt.Errorf("%s answered %q, login again: %w", method, clip.Message(replyErr.Message), loginErr)
			}
			return c.roundTrip(ctx, w, method, params, out, false)
		}
		return c.wrap(method, &Error{
			Code:    replyErr.Code,
			Message: replyErr.Message,
			Data:    replyErr.Data,
		})
	}

	if out != nil {
		if err := decodeResult(raw, out); err != nil {
			return c.wrap(method, fmt.Errorf("decode result: %w", decodeCause(err)))
		}
	}
	return nil
}

// Login obtains a session ID via Session.login and stores it. Each call opens
// a new session and hands the current one back; [Client.EnsureSession] is the
// one that keeps a usable session.
//
// Rate-limiting: every login that is rejected, by the CCU or with HTTP 401 or
// 403, sets a deadline using an exponential
// backoff, starting at [loginBaseBackoff] = 1 s and doubling each
// consecutive failure up to [loginMaxBackoff] = 60 s — from the first
// rejection, not after [loginMaxFailedAttempts] accumulate, or a
// misconfigured or exhausted-session-pool CCU gets hammered with
// back-to-back Session.login attempts before the throttle ever engages.
// A call arriving while that deadline is still in the future returns
// [hmrpc.ErrAuthFailure] immediately instead of waiting it out — see the
// comment inside the function for why the wait must never block here.
// The backoff and counter are reset on the first successful login.
//
// A login that has begun is finished although ctx ends; Login then returns
// without waiting for it, and the next call uses the session.
func (c *Client) Login(ctx context.Context) error {
	if c.cfg.username == "" {
		return nil
	}
	return c.sessionStep(ctx, "Session.login", c.login)
}

// sessionStep runs step, a change of the client's session, under
// sessionLoginMu. Once begun the step is finished whatever becomes of ctx:
// the CCU opens a session for a login it received although nobody reads the
// answer, and a session whose id is lost takes a place in the CCU's small
// pool until it idles out. The caller waits no longer than ctx lives; the
// step keeps the lock until it is done.
func (c *Client) sessionStep(ctx context.Context, method string, step func(context.Context) error) error {
	if err := c.sessionLoginMu.lock(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		c.sessionLoginMu.unlock()
		return err
	}
	done := make(chan error, 1)
	go func() {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), max(DefaultTimeout, c.httpClient.Timeout))
		defer cancel()
		err := step(sctx)
		c.sessionLoginMu.unlock()
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return c.wrap(method, fmt.Errorf("%w: %w", hmrpc.ErrNoConnection, ctx.Err()))
	}
}

// ErrClosed is returned for a call on a client after [Client.Close].
var ErrClosed = errors.New("jsonrpc: client closed")

// Close ends the client: it hands the session back to the CCU, as
// [Client.Logout] does within ctx, and every later call fails with
// [ErrClosed] instead of opening another session. A login still under way
// when ctx ends gives its session back by itself. Calls in progress finish.
// Safe to call more than once.
func (c *Client) Close(ctx context.Context) error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return c.Logout(ctx)
}

func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// login is [Client.Login] for a caller that holds sessionLoginMu and has
// credentials.
func (c *Client) login(ctx context.Context) error {
	if c.isClosed() {
		return c.wrap("Session.login", ErrClosed)
	}

	// Enforce backoff from the first failure, not from the tenth — a
	// caller gating this on loginMaxFailedAttempts would let the first
	// ten rejected logins fire back-to-back with no delay at all, which
	// is exactly what keeps an exhausted CCU session pool exhausted
	// (every immediate retry claims the slot a concurrent WebUI session
	// just freed).
	//
	// The wait itself never runs here: the caller holds sessionLoginMu
	// across the call, and every other Call() without a fresh session
	// blocks on that same lock before its own request. Sleeping here would therefore
	// serialize every caller behind one caller's backoff instead of
	// just delaying the next actual login attempt. Fail fast instead —
	// the deadline naturally elapses between calls, and whichever caller
	// arrives after it makes the next real attempt.
	c.mu.Lock()
	wait := time.Until(c.nextLoginAttempt)
	c.mu.Unlock()
	if wait > 0 {
		return c.wrap("Session.login", fmt.Errorf("%w: login backoff active, retry in %s", hmrpc.ErrAuthFailure, wait.Round(time.Millisecond)))
	}

	// A login that displaces a live session must hand the old slot back: the
	// CCU's session pool is small and shared with its WebUI. The ladder's own
	// callers (loginOrRenew, reloginLocked) have already released and cleared
	// the session they abandoned, so this is a no-op for them — it exists for
	// [Client.Login].
	c.mu.Lock()
	displaced := c.sessionID
	c.mu.Unlock()
	c.logoutStale(ctx, displaced)

	params := Params{
		"username": c.cfg.username,
		"password": c.cfg.password,
	}
	var session string
	if err := c.callOnce(ctx, "Session.login", params, &session); err != nil {
		// The CCU signals wrong credentials and an exhausted session pool
		// with the same JSON-RPC error 501 (OpenCCU-Base
		// www/api/methods/session/login.tcl:54-56). Both engage the backoff:
		// retrying at full speed against a CCU whose pool is full is what
		// keeps it full. A login page that is not available (503, :50-52) says
		// nothing about the credentials and is handled like an HTTP 503.
		if jerr, ok := errors.AsType[*Error](err); ok {
			if jerr.Code == http.StatusServiceUnavailable {
				return fmt.Errorf("%w: %w", hmrpc.ErrInternalBackendException, err)
			}
			attempt := c.noteLoginFailure()
			c.logger.Log(ctx, loginFailureLevel(attempt), "jsonrpc login rejected by CCU",
				slog.String("host", c.host),
				slog.Int("code", jerr.Code),
				slog.String("message", clip.Message(jerr.Message)),
				slog.Int("attempt", attempt))
			return c.wrap("Session.login", fmt.Errorf("%w: %s", hmrpc.ErrAuthFailure, clip.Message(jerr.Message)))
		}
		if errors.Is(err, hmrpc.ErrAuthFailure) {
			// HTTP 401 or 403: whatever answers in front of the API refused
			// the login, and the next call would only send the password again.
			attempt := c.noteLoginFailure()
			c.logger.Log(ctx, loginFailureLevel(attempt), "jsonrpc login refused over HTTP (401 or 403)",
				slog.String("host", c.host),
				slog.Int("attempt", attempt))
			return err
		}
		// Transport/server error — not the credentials' fault; leave the
		// auth-failure counter alone so a transient outage is not penalised.
		return err
	}
	if session == "" {
		attempt := c.noteLoginFailure()
		c.logger.Log(ctx, loginFailureLevel(attempt), "jsonrpc login failed (wrong credentials?)",
			slog.String("host", c.host),
			slog.Int("attempt", attempt))
		return c.wrap("Session.login", hmrpc.ErrAuthFailure)
	}

	// Success: store session and reset failure counters. The freshness
	// stamp lets the next Call skip an immediate Session.renew round-trip.
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		c.logoutStale(ctx, session)
		return c.wrap("Session.login", ErrClosed)
	}
	c.sessionID = session
	c.lastSessionRefresh = time.Now()
	c.failedLoginAttempts = 0
	c.currentBackoff = 0
	c.nextLoginAttempt = time.Time{}
	c.mu.Unlock()
	c.logger.Debug("jsonrpc session established", slog.String("host", c.host))
	return nil
}

// loginFailureLevel is warn for the first [loginMaxFailedAttempts]
// consecutive rejections and error after that.
func loginFailureLevel(attempt int) slog.Level {
	if attempt > loginMaxFailedAttempts {
		return slog.LevelError
	}
	return slog.LevelWarn
}

// noteLoginFailure records one rejected login and advances the exponential
// backoff, returning the new consecutive-failure count. Both counters reset
// on the next successful login.
func (c *Client) noteLoginFailure() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failedLoginAttempts++
	if c.currentBackoff == 0 {
		c.currentBackoff = loginBaseBackoff
	} else {
		c.currentBackoff = min(time.Duration(float64(c.currentBackoff)*loginBackoffMultiplier), loginMaxBackoff)
	}
	c.nextLoginAttempt = time.Now().Add(c.currentBackoff)
	return c.failedLoginAttempts
}

// Logout releases the session on the CCU and clears local state.
// Safe to call when no session is active. It waits for a login that is under
// way, as long as ctx allows, and ends the session that login opened.
func (c *Client) Logout(ctx context.Context) error {
	if err := c.sessionLoginMu.lock(ctx); err != nil {
		return err
	}
	defer c.sessionLoginMu.unlock()
	c.mu.Lock()
	session := c.sessionID
	c.sessionID = ""
	c.mu.Unlock()
	if session == "" {
		return nil
	}
	return c.callOnce(ctx, "Session.logout", Params{sessionParamKey: session}, nil)
}

// Renew extends the lifetime of the active session without obtaining a new
// one. When no session is active, Renew is a no-op (returns nil) — operators
// can call it unconditionally as part of a keepalive job.
//
// Freshness guard: if the session was renewed within [jsonSessionAge] (90 s),
// the HTTP round-trip is skipped and the call returns nil immediately.
//
// CCU response: the JSON boolean `true`. Session.renew extends the session
// in place and does NOT mint a new ID — the handler touches the session and
// answers with a literal `true` (OpenCCU-Base
// www/api/methods/session/renew.tcl:14-19). A session the CCU no longer holds
// is refused before that, with code 400. Decoding the reply as anything
// else turns every successful renewal into a decode error, and the caller
// then abandons a perfectly healthy session and opens a fresh one — one
// leaked CCU session per freshness window, until the CCU's session pool is
// exhausted and no one (including the WebUI) can log in any more.
func (c *Client) Renew(ctx context.Context) error {
	return c.sessionStep(ctx, "Session.renew", c.renew)
}

// renew is [Client.Renew] for a caller that holds sessionLoginMu.
func (c *Client) renew(ctx context.Context) error {
	c.mu.Lock()
	session := c.sessionID
	recentlyRefreshed := !c.lastSessionRefresh.IsZero() && time.Since(c.lastSessionRefresh) < jsonSessionAge
	c.mu.Unlock()
	if session == "" {
		return nil
	}
	// Skip the HTTP round-trip when the session was renewed recently.
	if recentlyRefreshed {
		return nil
	}
	var renewed bool
	if err := c.callOnce(ctx, "Session.renew", Params{sessionParamKey: session}, &renewed); err != nil {
		return err
	}
	if !renewed {
		// No CCU handler answers false; a backend that does has rejected the
		// renewal. Force a fresh Login on the next Call by dropping the ID.
		c.invalidateSession()
		return c.wrap("Session.renew", hmrpc.ErrAuthFailure)
	}
	// Keep the session ID: the CCU renewed the one we sent.
	c.mu.Lock()
	c.lastSessionRefresh = time.Now()
	c.mu.Unlock()
	c.logger.Debug("jsonrpc session renewed", slog.String("host", c.host))
	return nil
}

// logoutStale releases a session the client is about to abandon so the CCU
// frees the slot immediately instead of holding it until the session idles
// out. The CCU's session pool is small, and a login that finds it full fails
// with "invalid credentials or too many sessions" — which locks the operator
// out of the WebUI as well, not just this client.
//
// Best-effort by design: a session the CCU has already dropped (reboot, idle
// timeout) makes the logout fail, which is expected and must never block the
// fresh login that follows. The call is detached from ctx so a cancelled
// request still frees the slot.
func (c *Client) logoutStale(ctx context.Context, session string) {
	if session == "" || c.cfg.username == "" {
		return
	}
	// Drop the cached ID first, so that no call takes a session that is
	// about to end.
	c.invalidateSession()

	logoutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), staleLogoutTimeout)
	defer cancel()
	if err := c.callOnce(logoutCtx, "Session.logout", Params{sessionParamKey: session}, nil); err != nil {
		c.logger.Debug("jsonrpc stale session logout failed",
			slog.String("host", c.host),
			slog.String("err", err.Error()))
		return
	}
	c.logger.Debug("jsonrpc stale session released", slog.String("host", c.host))
}

// EnsureSession guarantees the client holds a usable CCU session, renewing
// the current one or logging in when there is none. It is the session ladder
// every caller should reach for; [Client.Login] unconditionally opens a NEW
// session and is only correct when the old one is known to be unusable.
//
// A caller needs this when it authenticates against another CCU endpoint by
// session ID ([Client.SessionID]) instead of going through [Client.Call],
// such as the backup and firmware CGIs.
func (c *Client) EnsureSession(ctx context.Context) error {
	return c.loginOrRenew(ctx)
}

// loginOrRenew keeps the CCU session usable ahead of a call: with no
// cached session it logs in; with one it renews (subject to the
// [jsonSessionAge] freshness guard) and falls back to a fresh login when
// the CCU rejects the renewal. It runs before every call. No-op without
// credentials.
func (c *Client) loginOrRenew(ctx context.Context) error {
	if c.cfg.username == "" {
		return nil
	}
	// Fast path: a valid, recently refreshed session needs neither a
	// network round-trip nor the login lock.
	if c.hasFreshSession() {
		return nil
	}
	// Serialize so a burst of concurrent callers at cold start does not
	// race into multiple parallel Session.login calls, which would create
	// several CCU sessions at once and trip the "too many sessions" limit.
	return c.sessionStep(ctx, "Session.login", c.ensureSession)
}

// ensureSession is [Client.loginOrRenew] for a caller that holds
// sessionLoginMu.
func (c *Client) ensureSession(ctx context.Context) error {
	// Re-check under the lock: another goroutine may have logged in or
	// renewed the session while we were waiting for it.
	if c.hasFreshSession() {
		return nil
	}
	c.mu.Lock()
	session := c.sessionID
	c.mu.Unlock()
	if session == "" {
		return c.login(ctx)
	}
	if err := c.renew(ctx); err != nil {
		// The CCU dropped the session (reboot, inactivity timeout) or the
		// renewal round-trip failed — a fresh login either recovers the
		// auth plane or surfaces the real connectivity problem. Release the
		// old slot first so a session the CCU still holds does not linger
		// until its idle timeout.
		c.logoutStale(ctx, session)
		return c.login(ctx)
	}
	return nil
}

// hasFreshSession reports whether a non-empty session was refreshed
// within the [jsonSessionAge] freshness window — the condition under
// which neither a login nor a renew round-trip is needed.
func (c *Client) hasFreshSession() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessionID != "" &&
		!c.lastSessionRefresh.IsZero() &&
		time.Since(c.lastSessionRefresh) < jsonSessionAge
}

// reloginLocked performs a fresh login serialized against concurrent
// callers. staleSession is the session ID the caller saw fail; if another
// goroutine has already established a newer session under the lock, this
// is a no-op so a burst of simultaneous auth failures triggers a single
// Session.login rather than one per caller.
func (c *Client) reloginLocked(ctx context.Context, staleSession string) error {
	return c.sessionStep(ctx, "Session.login", func(ctx context.Context) error { return c.relogin(ctx, staleSession) })
}

// relogin is [Client.reloginLocked] for a caller that holds sessionLoginMu.
func (c *Client) relogin(ctx context.Context, staleSession string) error {
	c.mu.Lock()
	current := c.sessionID
	c.mu.Unlock()
	if current != "" && current != staleSession {
		// Another goroutine already replaced the stale session; reuse it.
		return nil
	}
	// Hand the slot back before taking a new one. The session is usually
	// already dead here (that is why the call failed), but a 400 raised by a
	// privilege mismatch leaves it very much alive — and abandoning it would
	// burn a slot for nothing.
	c.logoutStale(ctx, staleSession)
	return c.login(ctx)
}

// SessionID returns the currently cached session ID (empty when logged out).
// A caller authenticating another CCU endpoint by session reads it here.
func (c *Client) SessionID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessionID
}

// IsActivated reports whether the client currently holds an active CCU
// JSON-RPC session (i.e. a non-empty session ID).
func (c *Client) IsActivated() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessionID != ""
}

func (c *Client) paramsWithSession(params Params) Params {
	c.mu.Lock()
	session := c.sessionID
	c.mu.Unlock()
	if session == "" {
		return params
	}
	out := make(Params, len(params)+1)
	maps.Copy(out, params)
	out[sessionParamKey] = session
	return out
}

func (c *Client) invalidateSession() {
	c.mu.Lock()
	c.sessionID = ""
	c.mu.Unlock()
}

// invalidateStaleSession drops the cached session only while it is still
// the one that failed. A session another caller established in the
// meantime is left alone — it has not been shown to be unusable, and
// dropping it would send every subsequent call through a needless login.
func (c *Client) invalidateStaleSession(stale string) {
	if stale == "" {
		return
	}
	c.mu.Lock()
	if c.sessionID == stale {
		c.sessionID = ""
	}
	c.mu.Unlock()
}

// sessionOf returns the session ID a request carried, or "" when it was
// sent unauthenticated.
func sessionOf(params Params) string {
	s, _ := params[sessionParamKey].(string)
	return s
}

// CheckSupportedMethods probes the CCU for all available JSON-RPC method
// names via system.listMethods, caches the result, and returns the set.
// Subsequent calls return the cached result without an HTTP round-trip.
//
// [Client.IsMethodSupported] answers from the cached set.
//
// When system.listMethods itself is not supported or returns an error, the
// method set is recorded as empty and an error is returned; callers should
// treat an empty set as "unknown" and attempt the actual calls
// optimistically.
func (c *Client) CheckSupportedMethods(ctx context.Context) (map[string]bool, error) {
	c.mu.Lock()
	if c.supportedMethods != nil {
		m := c.supportedMethods
		c.mu.Unlock()
		return m, nil
	}
	c.mu.Unlock()

	// system.listMethods returns either:
	// - a JSON array of objects with a "name" field (the CCU), or
	// - a JSON array of plain strings.
	// We decode into []any and handle both shapes.
	var rawResult []any
	err := c.Call(ctx, "system.listMethods", nil, &rawResult)
	supported := make(map[string]bool)
	if err == nil {
		for _, entry := range rawResult {
			switch v := entry.(type) {
			case string:
				if v != "" {
					supported[v] = true
				}
			case map[string]any:
				if name, ok := v["name"].(string); ok && name != "" {
					supported[name] = true
				}
			}
		}
	}

	_, answered := errors.AsType[*Error](err)
	if err == nil || answered {
		// Only an answer of the CCU is worth keeping; after an outage the
		// next call asks again.
		c.mu.Lock()
		c.supportedMethods = supported
		c.mu.Unlock()
	}

	if err != nil {
		return supported, fmt.Errorf("jsonrpc.CheckSupportedMethods: %w", err)
	}
	return supported, nil
}

// IsMethodSupported reports whether method is present in the cached
// supported-methods set. Returns true when [Client.CheckSupportedMethods] has
// not yet been called (optimistic: unknown = assume supported), and true
// when the method was found. Returns false only when the set is populated
// and the method is absent.
func (c *Client) IsMethodSupported(method string) bool {
	c.mu.Lock()
	m := c.supportedMethods
	c.mu.Unlock()
	if len(m) == 0 {
		return true // not yet probed — optimistic
	}
	return m[method]
}

func (c *Client) acquire(ctx context.Context) error {
	select {
	case c.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) release() { <-c.sem }

func (c *Client) wrap(method string, err error) error {
	return hmrpc.WithContext(err, hmrpc.Context{
		Protocol: hmrpc.JSONRPC,
		Method:   method,
		Host:     c.host,
	})
}
