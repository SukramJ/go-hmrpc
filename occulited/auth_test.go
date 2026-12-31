// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/pairingcode"
	"sukramj.dev/go-hmrpc/occulited"
)

func TestExpandScopesAppliesTheImplications(t *testing.T) {
	t.Parallel()
	cases := []struct {
		stored []string
		want   []string
	}{
		{[]string{"rpc:admin"}, []string{"rpc:admin", "rpc:configure", "rpc:operate", "rpc:read"}},
		{[]string{"meta:write", "system:write"}, []string{"led", "meta:read", "meta:write", "system:read", "system:write"}},
		{[]string{"addons:write"}, []string{"addons:write", "system:read"}},
		{[]string{"auth:admin"}, []string{"auth:admin", "self"}},
		{[]string{"power"}, []string{"power"}},
		{[]string{"rpc:operate", "rpc:read"}, []string{"rpc:operate", "rpc:read"}},
		{nil, []string{}},
	}
	for _, tc := range cases {
		if got := occulited.SortedScopes(occulited.ExpandScopes(tc.stored)); !slices.Equal(got, tc.want) {
			t.Errorf("ExpandScopes(%v) = %v, want %v", tc.stored, got, tc.want)
		}
	}
	all := occulited.ExpandScopes([]string{"*"})
	for _, s := range []string{"*", "power", "backup", "radio:keys", "rpc:admin", "meta:write", "self"} {
		if !all[s] {
			t.Errorf("* does not grant %s", s)
		}
	}
}

// stateBox answers GET /api/auth/v1/state like the box: a known token is
// authenticated with its stored scopes, any other credential is not.
func stateBox(t *testing.T, tokens map[string][]string) *box {
	t.Helper()
	return newBox(t, map[string]http.HandlerFunc{
		"GET /api/auth/v1/state": func(w http.ResponseWriter, r *http.Request) {
			tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			scopes, ok := tokens[tok]
			if !ok {
				writeJSON(w, http.StatusOK, `{"authenticated":false,"setup_required":false}`)
				return
			}
			writeJSON(w, http.StatusOK, mustJSON(t, map[string]any{
				"authenticated": true, "user": "token:test", "scopes": scopes,
			}))
		},
	})
}

// TestAuthStateReportsTheTokensScopes reads the auth state of a scoped
// token: authenticated, the stored scopes, and a granted set with the
// implications. An unknown token is not authenticated and is granted
// nothing.
func TestAuthStateReportsTheTokensScopes(t *testing.T) {
	t.Parallel()
	const token = "olt_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	b := stateBox(t, map[string][]string{token: {"rpc:configure", "meta:read"}})

	st, err := newClient(t, b.URL(), token).AuthState(context.Background())
	if err != nil {
		t.Fatalf("AuthState: %v", err)
	}
	if !st.Authenticated || st.User != "token:test" || !slices.Contains(st.Scopes, "rpc:configure") {
		t.Fatalf("state = %+v", st)
	}
	granted := st.Granted()
	for _, s := range []string{"rpc:configure", "rpc:operate", "rpc:read", "meta:read"} {
		if !granted[s] {
			t.Errorf("granted set lacks %s: %v", s, occulited.SortedScopes(granted))
		}
	}
	if granted["power"] || granted["meta:write"] {
		t.Errorf("granted set holds scopes the token does not have: %v", occulited.SortedScopes(granted))
	}

	unknown, err := newClient(t, b.URL(), "olt_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb").AuthState(context.Background())
	if err != nil {
		t.Fatalf("AuthState with an unknown token: %v", err)
	}
	if unknown.Authenticated || len(unknown.Granted()) != 0 {
		t.Errorf("an unknown token reads as %+v", unknown)
	}
	if off := (occulited.AuthState{AuthOff: true}).Granted(); !off["power"] || !off["rpc:admin"] {
		t.Errorf("auth off grants %v, want everything", occulited.SortedScopes(off))
	}
}

// TestLoginVerifiesAccountsWithoutTheToken pins the account check: the
// login carries the account's credentials and not the client's token, a
// wrong password is an authentication failure, and the logout closes the
// session with the session id as the bearer.
func TestLoginVerifiesAccountsWithoutTheToken(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{
		"POST /api/auth/v1/login": func(w http.ResponseWriter, r *http.Request) {
			var body struct{ Username, Password string }
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.Username != "anna" || body.Password != "correct horse" {
				writeJSON(w, http.StatusUnauthorized, `{"error":"unauthenticated","message":"wrong username or password"}`)
				return
			}
			writeJSON(w, http.StatusOK, `{"sid":"S3SS10N","user":"anna","role":"user","level":"operate","account_id":"a1"}`)
		},
		"POST /api/auth/v1/logout": answer(http.StatusOK, `{"ok":true}`),
	})
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()

	res, err := c.Login(ctx, "anna", "correct horse")
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
	if res.SID != "S3SS10N" || res.Level != "operate" || res.User != "anna" || res.AccountID != "a1" {
		t.Fatalf("login result = %+v", res)
	}
	if r := b.last(t); r.auth != "" || !strings.Contains(r.body, `"username":"anna"`) {
		t.Errorf("login request %+v", r)
	}
	if err := c.Logout(ctx, res.SID); err != nil {
		t.Errorf("Logout: %v", err)
	}
	if r := b.last(t); r.auth != "Bearer S3SS10N" || r.body != "{}" {
		t.Errorf("logout request %+v", r)
	}
	if _, err := c.Login(ctx, "anna", "wrong"); !errors.Is(err, hmrpc.ErrAuthFailure) {
		t.Errorf("wrong password: err = %v, want ErrAuthFailure", err)
	}
	if err := c.Logout(ctx, "gone"); err != nil {
		t.Errorf("Logout of an unknown session: %v", err)
	}
	b.handle("POST /api/auth/v1/logout", answer(http.StatusInternalServerError, `{"error":"internal"}`))
	if err := c.Logout(ctx, res.SID); err == nil {
		t.Error("a failing logout reported success")
	}
}

// pairingBox plays the box's side of the pairing protocol: it checks the
// client's commitment against the nonce the first poll reveals, computes
// the code from the same inputs, and approves once the test enters it.
type pairingBox struct {
	t           *testing.T
	fingerprint func() string
	mu          sync.Mutex
	commit      string
	nonce       []byte
	clientNonce []byte
	approved    bool
	delivered   bool
	cancelled   bool
	request     map[string]any
	lastQuery   url.Values
}

const pairingPoll = "p0ll-s3cret"

func (p *pairingBox) handler(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/api/auth/v1/pairing/request":
		if r.Header.Get("Authorization") != "" {
			p.t.Errorf("pairing request carried a credential")
		}
		_ = json.NewDecoder(r.Body).Decode(&p.request)
		p.commit, _ = p.request["commit"].(string)
		p.nonce = []byte("box-nonce-0123456789")
		writeJSON(w, http.StatusAccepted, mustJSON(p.t, map[string]any{
			"id": "0123456789abcdef", "poll": pairingPoll, "nonce": hex.EncodeToString(p.nonce),
			"expires_in": 300, "interval": 2, "fingerprint": p.fingerprint(),
		}))
	case r.URL.Path == "/api/auth/v1/pairing/request/0123456789abcdef":
		if r.Header.Get("Authorization") != "Pairing "+pairingPoll {
			writeJSON(w, http.StatusUnauthorized, `{"error":"unauthenticated"}`)
			return
		}
		if r.Method == http.MethodDelete {
			p.cancelled = true
			writeJSON(w, http.StatusOK, `{"ok":true}`)
			return
		}
		p.lastQuery = r.URL.Query()
		cn, err := hex.DecodeString(r.URL.Query().Get("client_nonce"))
		sum := sha256.Sum256(cn)
		if err != nil || hex.EncodeToString(sum[:]) != p.commit {
			writeJSON(w, http.StatusBadRequest, `{"error":"commit-mismatch"}`)
			return
		}
		p.clientNonce = cn
		switch {
		case p.delivered:
			writeJSON(w, http.StatusNotFound, `{"error":"unknown-request"}`)
		case p.approved:
			p.delivered = true
			writeJSON(w, http.StatusOK, `{"state":"approved","token":"olt_cccccccccccccccccccccccccccccccc","name":"test","scopes":["rpc:operate","meta:read"]}`)
		default:
			writeJSON(w, http.StatusOK, `{"state":"pending"}`)
		}
	default:
		http.NotFound(w, r)
	}
}

// code is what the box's administrator sees: the code over the nonce the box
// sent, the client nonce it was shown and its own certificate. The tests of
// pairingcode hold the derivation itself to fixed vectors.
func (p *pairingBox) code() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	fp, _ := hex.DecodeString(p.fingerprint())
	return pairingcode.Binding{BoxNonce: p.nonce, ClientNonce: p.clientNonce, Certificate: fp}.Code()
}

func (p *pairingBox) approve() {
	p.mu.Lock()
	p.approved = true
	p.mu.Unlock()
}

// TestPairingYieldsATokenOnceApproved runs the whole client pairing: the
// request, the first poll that reveals the nonce, the administrator
// approving with the code the box shows (which must equal the client's),
// and the one approved answer carrying the token.
func TestPairingYieldsATokenOnceApproved(t *testing.T) {
	t.Parallel()
	pb := &pairingBox{t: t, fingerprint: func() string { return "" }}
	srv := httptest.NewServer(http.HandlerFunc(pb.handler))
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL, testToken)
	ctx := context.Background()

	p, err := c.StartPairing(ctx, occulited.PairingRequest{
		App: "test-app", AppVersion: "1.0", Instance: "one", Name: "Test App (one)",
		Access:  occulited.PairingAccessControl,
		Purpose: map[string]string{"devices": "switch devices", "names": "show names", "system": "show status"},
	})
	if err != nil {
		t.Fatalf("StartPairing: %v", err)
	}
	if len(p.Code) != 6 || p.Fingerprint != "" || p.ExpiresIn != 5*time.Minute || p.Interval != 2*time.Second {
		t.Fatalf("pairing = %+v, want six digits and no fingerprint over HTTP", p)
	}
	access, _ := pb.request["access"].(map[string]any)
	if pb.request["app"] != "test-app" || access["devices"] != "operate" || access["names"] != "read" {
		t.Errorf("pairing request body %v", pb.request)
	}
	res, err := c.PollPairing(ctx, p, 0)
	if err != nil || res.State != occulited.PairingPending {
		t.Fatalf("first poll = %+v, %v; want pending", res, err)
	}
	if got := pb.code(); got != p.Code {
		t.Fatalf("the box computes %s, the client shows %s", got, p.Code)
	}
	pb.approve()
	approved, err := c.PollPairing(ctx, p, 45*time.Second)
	if err != nil || approved.State != occulited.PairingApproved || approved.Token == "" ||
		!slices.Contains(approved.Scopes, "rpc:operate") {
		t.Fatalf("approved = %+v, %v", approved, err)
	}
	pb.mu.Lock()
	wait := pb.lastQuery.Get("wait")
	pb.mu.Unlock()
	if wait != "30" {
		t.Errorf("poll wait %q, want the 30 s cap", wait)
	}
	var apiErr *occulited.APIError
	if _, err := c.PollPairing(ctx, p, time.Second); !errors.As(err, &apiErr) || apiErr.Status != http.StatusNotFound {
		t.Errorf("poll after the approved answer: %v, want 404", err)
	}
	if err := c.CancelPairing(ctx, p); err != nil || !pb.cancelled {
		t.Errorf("CancelPairing: %v (cancelled %v)", err, pb.cancelled)
	}
}

// TestPairingOverTLSBindsTheCertificate: over HTTPS the box reports the
// certificate it serves; the client accepts the pairing only when that is
// the certificate it saw, and the code binds it.
func TestPairingOverTLSBindsTheCertificate(t *testing.T) {
	t.Parallel()
	var srv *httptest.Server
	pb := &pairingBox{t: t, fingerprint: func() string { return occulited.Fingerprint(srv.Certificate()) }}
	srv = httptest.NewUnstartedServer(http.HandlerFunc(pb.handler))
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	c, err := occulited.New(occulited.Config{BaseURL: srv.URL, InsecureSkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	p, err := c.StartPairing(ctx, occulited.PairingRequest{App: "test-app", Access: occulited.PairingAccessRead})
	if err != nil {
		t.Fatalf("StartPairing: %v", err)
	}
	if p.Fingerprint != occulited.Fingerprint(srv.Certificate()) {
		t.Fatalf("fingerprint %q", p.Fingerprint)
	}
	if _, err := c.PollPairing(ctx, p, 0); err != nil {
		t.Fatal(err)
	}
	if got := pb.code(); got != p.Code {
		t.Errorf("the box computes %s, the client shows %s", got, p.Code)
	}
}

// TestPairingRefusesABrokenAnswer: an answer without the poll secret or
// with a nonce or fingerprint that is not hex is a protocol violation, and
// a box that refuses pairing answers an API error with its code.
func TestPairingRefusesABrokenAnswer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body string
		status     int
		check      func(error) bool
	}{
		{"no poll", `{"id":"x","nonce":"00","fingerprint":""}`, http.StatusAccepted, func(err error) bool { return errors.Is(err, occulited.ErrProtocol) }},
		{"bad nonce", `{"id":"x","poll":"p","nonce":"zz","fingerprint":""}`, http.StatusAccepted, func(err error) bool { return errors.Is(err, occulited.ErrProtocol) }},
		{"not json", `<html>`, http.StatusAccepted, func(err error) bool { return errors.Is(err, occulited.ErrProtocol) }},
		{"pairing off", `{"error":"pairing-off","message":"pairing is switched off"}`, http.StatusForbidden, func(err error) bool {
			var apiErr *occulited.APIError
			return errors.As(err, &apiErr) && apiErr.Code == occulited.CodePairingOff
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := newBox(t, map[string]http.HandlerFunc{"POST /api/auth/v1/pairing/request": answer(tc.status, tc.body)})
			_, err := newClient(t, b.URL(), "").StartPairing(context.Background(), occulited.PairingRequest{App: "test-app"})
			if !tc.check(err) {
				t.Errorf("StartPairing = %v", err)
			}
		})
	}
	// A fingerprint that is not hex cannot be compared with a seen one
	// over TLS; over HTTP it differs from the empty seen one already.
	b := newBox(t, map[string]http.HandlerFunc{"POST /api/auth/v1/pairing/request": answer(http.StatusAccepted,
		`{"id":"x","poll":"p","nonce":"00","fingerprint":"zz"}`)})
	if _, err := newClient(t, b.URL(), "").StartPairing(context.Background(), occulited.PairingRequest{App: "a"}); !errors.Is(err, occulited.ErrPairingFingerprintMismatch) {
		t.Errorf("non-hex fingerprint over HTTP: %v", err)
	}
	b = newBox(t, map[string]http.HandlerFunc{"DELETE /api/auth/v1/pairing/request/x": answer(http.StatusNotFound, `{"error":"unknown-request"}`)})
	if err := newClient(t, b.URL(), "").CancelPairing(context.Background(), &occulited.Pairing{ID: "x"}); err == nil {
		t.Error("cancelling an unknown pairing succeeded")
	}
}

// TestPairingAbortsOnAFingerprintMismatch is the negative control of the
// interception check: a box that reports a certificate fingerprint the
// connection did not see (here: any fingerprint over plain HTTP) aborts
// the pairing instead of showing a code.
func TestPairingAbortsOnAFingerprintMismatch(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"id":"0123456789abcdef","poll":"ab","nonce":"00ff","expires_in":300,"interval":2,"fingerprint":"aa"}`))
	}))
	t.Cleanup(srv.Close)
	_, err := newClient(t, srv.URL, "").StartPairing(context.Background(), occulited.PairingRequest{
		App: "test-app", Access: occulited.PairingAccessRead,
	})
	if !errors.Is(err, occulited.ErrPairingFingerprintMismatch) {
		t.Fatalf("StartPairing = %v, want ErrPairingFingerprintMismatch", err)
	}
}

// authStateServer answers GET /api/auth/v1/state the way the box does:
// authenticated with a role for the one known session, unauthenticated
// for anything else. Every Authorization header it sees is recorded.
func authStateServer(t *testing.T, session string, seen *[]string) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		*seen = append(*seen, r.Header.Get("Authorization"))
		mu.Unlock()
		if r.URL.Path != "/api/auth/v1/state" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") == "Bearer "+session {
			_, _ = w.Write([]byte(`{"authenticated":true,"user":"alice","role":"admin"}`))
			return
		}
		_, _ = w.Write([]byte(`{"authenticated":false}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestAuthStateOfCarriesOnlyTheForeignCredential verifies a box session
// through a client that holds its own token: the box sees exactly the
// session as the bearer, never the client's token, and the role is decoded.
func TestAuthStateOfCarriesOnlyTheForeignCredential(t *testing.T) {
	t.Parallel()
	const (
		session = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
		own     = "olt_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)
	var seen []string
	srv := authStateServer(t, session, &seen)
	c := newClient(t, srv.URL, own)

	st, err := c.AuthStateOf(context.Background(), session)
	if err != nil {
		t.Fatalf("AuthStateOf: %v", err)
	}
	if !st.Authenticated || st.User != "alice" || st.Role != "admin" {
		t.Fatalf("state = %+v, want authenticated alice with role admin", st)
	}
	if want := []string{"Bearer " + session}; !slices.Equal(seen, want) {
		t.Fatalf("Authorization headers = %v, want %v", seen, want)
	}

	// The override is per request: the client's own call still carries
	// its own token afterwards.
	if _, err := c.AuthState(context.Background()); err != nil {
		t.Fatalf("AuthState: %v", err)
	}
	if got := seen[len(seen)-1]; got != "Bearer "+own {
		t.Fatalf("own call carried %q, want the client's token", got)
	}
}

// TestPeekAuthStateOfAsksWithoutTouching: a peek reaches the box as
// ?peek=1 with the foreign credential alone, the other two calls never carry
// the parameter, and the mark of the answer tells a box that peeked from one
// that does not know how.
func TestPeekAuthStateOfAsksWithoutTouching(t *testing.T) {
	t.Parallel()
	const (
		session = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
		own     = "olt_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)
	for name, knowsPeek := range map[string]bool{"box that peeks": true, "older box": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			var seen []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				seen = append(seen, r.Header.Get("Authorization")+" "+r.URL.RequestURI())
				mu.Unlock()
				mark := ""
				if knowsPeek && r.URL.Query().Get("peek") != "" {
					mark = `,"peek":true`
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"authenticated":true,"user":"alice","level":"operate"` + mark + `}`))
			}))
			t.Cleanup(srv.Close)
			c := newClient(t, srv.URL, own)

			st, err := c.PeekAuthStateOf(context.Background(), session)
			if err != nil {
				t.Fatalf("PeekAuthStateOf: %v", err)
			}
			if !st.Authenticated || st.User != "alice" || st.Level != "operate" || st.Peeked != knowsPeek {
				t.Fatalf("state = %+v, want authenticated alice with level operate and Peeked %v", st, knowsPeek)
			}
			for call, ask := range map[string]func() (occulited.AuthState, error){
				"AuthStateOf": func() (occulited.AuthState, error) { return c.AuthStateOf(context.Background(), session) },
				"AuthState":   func() (occulited.AuthState, error) { return c.AuthState(context.Background()) },
			} {
				if st, err := ask(); err != nil || st.Peeked {
					t.Fatalf("%s = %+v, %v; want no error and Peeked false", call, st, err)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			slices.Sort(seen[1:])
			want := []string{
				"Bearer " + session + " /api/auth/v1/state?peek=1",
				"Bearer " + session + " /api/auth/v1/state",
				"Bearer " + own + " /api/auth/v1/state",
			}
			if !slices.Equal(seen, want) {
				t.Fatalf("requests = %q, want %q", seen, want)
			}
		})
	}
}

// TestAuthStateOfInvalidCredentialIsUnauthenticated: the route is open, so
// an unknown session reads as not authenticated rather than as an error.
func TestAuthStateOfInvalidCredentialIsUnauthenticated(t *testing.T) {
	t.Parallel()
	var seen []string
	srv := authStateServer(t, "ABCDEFGHIJKLMNOPQRSTUVWXYZ", &seen)
	st, err := newClient(t, srv.URL, "").AuthStateOf(context.Background(), "ZZZZZZZZZZZZZZZZZZZZZZZZZZ")
	if err != nil {
		t.Fatalf("AuthStateOf: %v", err)
	}
	if st.Authenticated || st.Role != "" {
		t.Fatalf("state = %+v, want unauthenticated", st)
	}
}

// TestAuthStateOfPropagatesATransportError: an unreachable box is an
// error, and the error never quotes the credential.
func TestAuthStateOfPropagatesATransportError(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := srv.URL
	srv.Close()
	const session = "QRSTUVWXYZ234567ABCDEFGHIJ"
	_, err := newClient(t, closedURL, "").AuthStateOf(context.Background(), session)
	if err == nil {
		t.Fatal("AuthStateOf against a closed server succeeded")
	}
	if !errors.Is(err, hmrpc.ErrNoConnection) {
		t.Errorf("error = %v, want ErrNoConnection", err)
	}
	if strings.Contains(err.Error(), session) {
		t.Errorf("error quotes the credential: %v", err)
	}
}

// TestAuthStateDecodesTheNonSessionMarkers: an auth-off box and a
// public-mode box mark their answer; both markers must survive decoding,
// because neither answer proves that somebody logged in.
func TestAuthStateDecodesTheNonSessionMarkers(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body          string
		wantOff, wantPublic bool
	}{
		{"auth off", `{"authenticated":true,"user":"admin","role":"admin","auth_off":true}`, true, false},
		{"public", `{"authenticated":true,"user":"public","role":"user","public":true}`, false, true},
		{"session", `{"authenticated":true,"user":"alice","role":"admin"}`, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(srv.Close)
			st, err := newClient(t, srv.URL, "").AuthStateOf(context.Background(), "ABCDEFGHIJKLMNOPQRSTUVWXYZ")
			if err != nil {
				t.Fatalf("AuthStateOf: %v", err)
			}
			if st.AuthOff != tc.wantOff || st.Public != tc.wantPublic {
				t.Fatalf("state = %+v, want auth_off=%v public=%v", st, tc.wantOff, tc.wantPublic)
			}
		})
	}
}

// TestAnswerBodyIsCapped: a success answer of exactly the cap decodes; one
// byte more is a protocol error naming the limit, never a silent truncation.
func TestAnswerBodyIsCapped(t *testing.T) {
	t.Parallel()
	answer := func(size int) string {
		const head, tail = `{"user":"`, `"}`
		return head + strings.Repeat("a", size-len(head)-len(tail)) + tail
	}
	for _, tc := range []struct {
		name    string
		size    int
		wantErr bool
	}{
		{"at the cap", occulited.AnswerBodyLimit, false},
		{"one byte over", occulited.AnswerBodyLimit + 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			body := answer(tc.size)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(body))
			}))
			t.Cleanup(srv.Close)
			st, err := newClient(t, srv.URL, "").AuthState(context.Background())
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("AuthState: %v", err)
				}
				if len(st.User) != tc.size-len(`{"user":""}`) {
					t.Fatalf("user length = %d, want the whole answer decoded", len(st.User))
				}
				return
			}
			if !errors.Is(err, occulited.ErrProtocol) {
				t.Fatalf("error = %v, want ErrProtocol", err)
			}
			if !strings.Contains(err.Error(), strconv.Itoa(occulited.AnswerBodyLimit)) {
				t.Fatalf("error %q does not name the limit", err)
			}
		})
	}
}
