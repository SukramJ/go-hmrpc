// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited

import (
	"context"
	"maps"
	"net/http"
	"net/url"
	"slices"
)

// The scopes this client names; the box knows a few more, such as
// power:halt, which power includes. A credential's stored list names only
// what was granted explicitly; [ExpandScopes] adds what each scope implies.
const (
	ScopeAll          = "*"
	ScopeMetaRead     = "meta:read"
	ScopeMetaWrite    = "meta:write"
	ScopeSystemRead   = "system:read"
	ScopeSystemWrite  = "system:write"
	ScopeLogsRead     = "logs:read"
	ScopeAddonsWrite  = "addons:write"
	ScopePower        = "power"
	ScopeBackup       = "backup"
	ScopeLED          = "led"
	ScopeRadioKeys    = "radio:keys"
	ScopeAuthAdmin    = "auth:admin"
	ScopeSelf         = "self"
	ScopeRPCRead      = "rpc:read"
	ScopeRPCOperate   = "rpc:operate"
	ScopeRPCConfigure = "rpc:configure"
	ScopeRPCAdmin     = "rpc:admin"
)

// scopeRule is one scope with everything it covers besides itself, the
// scopes reached through another one included.
type scopeRule struct {
	scope  string
	covers []string
}

// scopeRules holds every scope this client knows, area by area, as the
// scope table in occulited's system API documentation describes them.
var scopeRules = []scopeRule{
	// Names, rooms and functions.
	{scope: ScopeMetaRead},
	{scope: ScopeMetaWrite, covers: []string{ScopeMetaRead}},

	// Devices: every tier covers the tiers below it.
	{scope: ScopeRPCRead},
	{scope: ScopeRPCOperate, covers: []string{ScopeRPCRead}},
	{scope: ScopeRPCConfigure, covers: []string{ScopeRPCRead, ScopeRPCOperate}},
	{scope: ScopeRPCAdmin, covers: []string{ScopeRPCRead, ScopeRPCOperate, ScopeRPCConfigure}},

	// The box itself.
	{scope: ScopeLED},
	{scope: ScopeLogsRead},
	{scope: ScopeSystemRead},
	{scope: ScopeSystemWrite, covers: []string{ScopeSystemRead, ScopeLED}},
	{scope: ScopeAddonsWrite, covers: []string{ScopeSystemRead}},
	{scope: ScopePower},
	{scope: ScopeBackup},
	{scope: ScopeRadioKeys},

	// Accounts.
	{scope: ScopeSelf},
	{scope: ScopeAuthAdmin, covers: []string{ScopeSelf}},
}

// ExpandScopes returns the set of scopes a stored list grants: each scope,
// everything it implies (transitively), and for `*` every scope this
// client knows. The box reports the stored list; deciding what a
// credential may do needs the expansion.
func ExpandScopes(stored []string) map[string]bool {
	granted := make(map[string]bool, len(stored))
	for _, scope := range stored {
		// A scope this client does not know stands for itself.
		granted[scope] = true
	}
	full := granted[ScopeAll]
	for _, rule := range scopeRules {
		switch {
		case full:
			granted[rule.scope] = true
		case slices.Contains(stored, rule.scope):
			for _, covered := range rule.covers {
				granted[covered] = true
			}
		}
	}
	return granted
}

// sortedScopes renders an expanded set in a stable order. It has no
// production caller; the tests use it to compare scope sets deterministically.
func sortedScopes(set map[string]bool) []string {
	return slices.Sorted(maps.Keys(set))
}

// AuthState is GET /api/auth/v1/state for the client's own credential.
type AuthState struct {
	// User is "token:<name>" for an API token.
	User          string `json:"user"`
	Authenticated bool   `json:"authenticated"`
	// AuthOff reports a box whose authentication is switched off: every
	// request is allowed and Scopes is empty.
	AuthOff bool `json:"auth_off"`
	// Public reports that the box answered with its public (kiosk)
	// principal in place of a session it does not know.
	Public             bool `json:"public"`
	SetupRequired      bool `json:"setup_required"`
	MustChangePassword bool `json:"must_change_password"`
	// Level is the account's level behind an interactive session
	// ("read", "operate", "configure", "administer"); empty for an API
	// token.
	Level string `json:"level"`
	// Role is the older word the box derives from Level: "admin" for
	// "administer", otherwise "user"; empty for an API token.
	Role string `json:"role"`
	// Scopes is the credential's stored list, implications not expanded.
	Scopes []string `json:"scopes"`
	// Peeked reports that the box answered without counting the request as
	// activity of the session. False in the answer to [Client.PeekAuthStateOf]
	// means a box that does not know the parameter and has restarted the
	// session's idle time, or one whose authentication is switched off.
	Peeked bool `json:"peek"`
}

// AuthState reads the auth state of the client's credential. The route is
// open: an invalid token answers with Authenticated false rather than 401.
func (c *Client) AuthState(ctx context.Context) (AuthState, error) {
	return get[AuthState](ctx, c, "/api/auth/v1/state", nil)
}

// AuthStateOf reads the auth state of a foreign credential — typically a
// box session id a browser presented — instead of the client's own. The
// credential rides this one request only: it replaces the client's token
// rather than accompanying it, and it is never stored, logged, or quoted
// in an error. The route is open: an invalid credential answers with
// Authenticated false rather than an error.
//
// The box counts the request as activity of the session and restarts its
// idle time. [Client.PeekAuthStateOf] asks without that.
func (c *Client) AuthStateOf(ctx context.Context, credential string) (AuthState, error) {
	return c.authStateOf(ctx, credential, nil)
}

// PeekAuthStateOf is [Client.AuthStateOf] without counting as activity: the
// box leaves the session's idle time running. It is for a program that holds
// something open for a user's session and asks from time to time whether the
// session still stands; asking with AuthStateOf would keep it from ever
// idling out.
//
// The answer has [AuthState.Peeked] set. A box whose occulited is older
// than 2.0.0-beta.7 ignores the request to peek, counts it as activity and answers
// with Peeked false; the state itself is valid either way. A box in public
// mode does not answer a peek with its public principal, so an unknown
// session reads as not authenticated there.
func (c *Client) PeekAuthStateOf(ctx context.Context, credential string) (AuthState, error) {
	return c.authStateOf(ctx, credential, url.Values{"peek": {"1"}})
}

func (c *Client) authStateOf(ctx context.Context, credential string, query url.Values) (AuthState, error) {
	return call[AuthState](withoutCredential(ctx), c, request{
		method: http.MethodGet, path: "/api/auth/v1/state", query: query,
		header: http.Header{"Authorization": {"Bearer " + credential}},
	})
}

// Granted returns what the credential may do: the expanded scope set, or
// every scope this client knows on a box whose authentication is off.
func (s AuthState) Granted() map[string]bool {
	if s.AuthOff {
		return ExpandScopes([]string{ScopeAll})
	}
	if !s.Authenticated {
		return map[string]bool{}
	}
	return ExpandScopes(s.Scopes)
}

// LoginResult is the session a successful account login opens.
type LoginResult struct {
	SID       string `json:"sid"`
	AccountID string `json:"account_id"`
	User      string `json:"user"`
	// MustChangePassword is set for an account whose password has to be
	// changed on the box before it may do anything else.
	MustChangePassword bool   `json:"must_change_password"`
	Level              string `json:"level"`
	Role               string `json:"role"`
}

type loginBody struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// Login checks an account's username and password against the box and
// opens a session there. The request carries no API token: the credential
// under test is the account's own. A wrong password is an *APIError that
// matches [hmrpc.ErrAuthFailure].
func (c *Client) Login(ctx context.Context, username, password string) (LoginResult, error) {
	body, err := marshal(loginBody{Username: username, Password: password})
	if err != nil {
		return LoginResult{}, err
	}
	return call[LoginResult](withoutCredential(ctx), c, request{
		method: http.MethodPost, path: "/api/auth/v1/login", body: body,
	})
}

// Logout closes a session opened by [Client.Login]. A caller that opens
// a session only to verify an account closes it again straight away.
func (c *Client) Logout(ctx context.Context, sid string) error {
	resp, err := c.send(withoutCredential(ctx), c.calls, request{
		method: http.MethodPost, path: "/api/auth/v1/logout", body: []byte("{}"),
		header: http.Header{"Authorization": {"Bearer " + sid}},
	})
	if err != nil {
		return err
	}
	return resp.Body.Close()
}
