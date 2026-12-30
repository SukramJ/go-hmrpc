// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"sukramj.dev/go-hmrpc/internal/httpx"
	"sukramj.dev/go-hmrpc/internal/pairingcode"
)

// Pairing error codes of the box that a caller branches on.
const (
	CodePairingOff = "pairing-off"
	CodeNotLocal   = "not-local"
	CodeSlowDown   = "slow_down"
)

// ErrPairingFingerprintMismatch reports that a pairing met a certificate other
// than its own: in [Client.StartPairing], the one the box says it serves is
// not the one the client saw; in [Client.PollPairing] and
// [Client.CancelPairing], the server presents another one than at the start.
// Something between the two may terminate TLS, or the box changed its
// certificate. Either way none of the pairing's secrets was sent to it. In the
// second case the error also carries a [*FingerprintError].
var ErrPairingFingerprintMismatch = errors.New("occulited: pairing aborted: the certificate is not the one the pairing belongs to — possible interception")

// Pairing states a poll reports.
const (
	PairingPending  = "pending"
	PairingApproved = "approved"
	PairingRejected = "rejected"
	PairingExpired  = "expired"
)

// PairingAccess is the access level a client asks for, per area. An empty
// area is not requested. The box turns the levels into scopes. A client that
// needs [ScopePower], [ScopeRadioKeys], [ScopeAuthAdmin] or [ScopeAll] cannot
// pair for it: its token is made on the box. The box has a fourth area,
// backup, which this client does not ask for
// (occulited internal/pairing/pairing.go:99,105 at 492a141).
type PairingAccess struct {
	System  string `json:"system,omitempty"`  // read | configure
	Devices string `json:"devices,omitempty"` // read | operate | configure | administer
	Names   string `json:"names,omitempty"`   // read | configure
}

// PairingRequest is what the client asks the box's administrator to
// approve.
type PairingRequest struct {
	App        string
	Instance   string
	Name       string
	Access     PairingAccess
	AppVersion string
	// Purpose explains, per requested area, what the access is for; the
	// administrator reads it next to the request.
	Purpose map[string]string
}

// Pairing is a started pairing: the code to show and what the polls need.
type Pairing struct {
	ID string
	// Code is the six digits the administrator enters on the box. Over TLS it
	// binds the box's nonce, the client's secret nonce and the certificate the
	// client saw: with another certificate in between, the two sides compute
	// different codes. Over plain HTTP there is no certificate to bind, and
	// whoever reads the connection reads the token as well.
	Code      string
	Interval  time.Duration
	ExpiresIn time.Duration
	// Fingerprint is the certificate fingerprint both sides agreed on;
	// empty over plain HTTP. The polls and the cancel of this pairing talk to
	// this certificate only. A client made for the token does so only when it
	// is given the fingerprint as [Config.TLSFingerprint].
	Fingerprint string

	// calls is the HTTP client held to Fingerprint; nil over plain HTTP.
	calls       *http.Client
	poll        string
	clientNonce []byte
}

// PairingResult is one poll's answer. Token, Name and Scopes are set only
// on the one approved answer; the box never repeats them.
type PairingResult struct {
	Name   string   `json:"name"`
	State  string   `json:"state"`
	Scopes []string `json:"scopes"`
	Token  string   `json:"token"`
}

// pairingAsk is the body that opens a pairing. Commit is the hex SHA-256 of
// the client's secret nonce.
type pairingAsk struct {
	App        string            `json:"app"`
	Instance   string            `json:"instance,omitempty"`
	Name       string            `json:"name,omitempty"`
	Commit     string            `json:"commit"`
	Access     PairingAccess     `json:"access"`
	AppVersion string            `json:"app_version,omitempty"`
	Purpose    map[string]string `json:"purpose,omitempty"`
}

// pairingOffer is the box's answer to a [pairingAsk]: the poll secret and
// the box's nonce, both times in seconds.
type pairingOffer struct {
	ID          string `json:"id"`
	Poll        string `json:"poll"`
	Nonce       string `json:"nonce"`
	Interval    int    `json:"interval"`
	ExpiresIn   int    `json:"expires_in"`
	Fingerprint string `json:"fingerprint"`
}

const pairingBase = "/api/auth/v1/pairing/request"

// pairingRoute is the path of the started pairing p. Its ID is the box's.
func pairingRoute(p *Pairing) (string, error) { return route(pairingBase, p.ID) }

// clientNonceLen is the size of the client's secret nonce; the box wants
// at least 16 bytes.
const clientNonceLen = 32

// StartPairing asks the box for an API token. It commits to a random
// secret nonce, sends the request (the route is open; no credential is
// attached), checks that the certificate fingerprint the box reports is the
// one this connection saw, and derives the code the administrator enters
// on the box. A box that refuses pairing answers an *APIError with Code
// [CodePairingOff] or [CodeNotLocal].
func (c *Client) StartPairing(ctx context.Context, pr PairingRequest) (*Pairing, error) {
	clientNonce := make([]byte, clientNonceLen)
	if _, err := rand.Read(clientNonce); err != nil {
		return nil, fmt.Errorf("occulited: pairing nonce: %w", err)
	}
	commit := sha256.Sum256(clientNonce)
	body, err := marshal(pairingAsk{
		App: pr.App, Instance: pr.Instance, Name: pr.Name, Commit: hex.EncodeToString(commit[:]),
		Access: pr.Access, AppVersion: pr.AppVersion, Purpose: pr.Purpose,
	})
	if err != nil {
		return nil, err
	}
	r := request{method: http.MethodPost, path: pairingBase, body: body}
	resp, err := c.send(withoutCredential(ctx), c.calls, r)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	seen := ""
	if resp.TLS != nil && len(resp.TLS.PeerCertificates) > 0 {
		seen = Fingerprint(resp.TLS.PeerCertificates[0])
	}
	ans, err := decodeBody[pairingOffer](c, resp, r)
	if err != nil {
		return nil, err
	}
	if ans.Fingerprint != seen {
		return nil, fmt.Errorf("%w (box %q, seen %q)", ErrPairingFingerprintMismatch, ans.Fingerprint, seen)
	}
	nonce, err := hex.DecodeString(ans.Nonce)
	if err != nil || ans.ID == "" || ans.Poll == "" {
		return nil, fmt.Errorf("occulited: %w: pairing answer without id, poll secret or hex nonce", ErrProtocol)
	}
	fp, err := hex.DecodeString(ans.Fingerprint)
	if err != nil {
		return nil, fmt.Errorf("occulited: %w: pairing fingerprint is not hex", ErrProtocol)
	}
	calls, err := c.pairingCalls(ans.Fingerprint)
	if err != nil {
		return nil, err
	}
	return &Pairing{
		calls:       calls,
		ID:          ans.ID,
		Code:        PairingCode(nonce, clientNonce, fp),
		Fingerprint: ans.Fingerprint,
		ExpiresIn:   time.Duration(ans.ExpiresIn) * time.Second,
		Interval:    time.Duration(ans.Interval) * time.Second,
		poll:        ans.Poll,
		clientNonce: clientNonce,
	}, nil
}

// pairingCalls returns the HTTP client for the requests that carry a
// pairing's secrets: held to the certificate with fingerprint, whatever c
// itself accepts, and without following a redirect, which would leave that
// certificate. Without a fingerprint (plain HTTP) it is nil.
func (c *Client) pairingCalls(fingerprint string) (*http.Client, error) {
	if fingerprint == "" {
		return nil, nil
	}
	tlsCfg, err := tlsConfig(Config{TLSFingerprint: fingerprint})
	if err != nil {
		return nil, err
	}
	t := httpx.OwnTransport()
	t.TLSClientConfig = tlsCfg
	return &http.Client{
		Timeout:       c.calls.Timeout,
		Transport:     NewTransport(t, StaticToken("")),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

// sendPairing sends r, a request of the started pairing p, with its poll
// secret. The certificate is checked in the TLS handshake, before the request
// goes out.
func (c *Client) sendPairing(ctx context.Context, p *Pairing, r request) (*http.Response, error) {
	r.header = http.Header{"Authorization": {"Pairing " + p.poll}}
	hc := p.calls
	if hc == nil {
		hc = c.calls
	}
	resp, err := c.send(withoutCredential(ctx), hc, r)
	if fe, ok := errors.AsType[*FingerprintError](err); ok && p.calls != nil {
		return nil, fmt.Errorf("%w: %w", ErrPairingFingerprintMismatch, fe)
	}
	return resp, err
}

// PollPairing asks for the pairing's state, waiting up to wait (at most
// 30 s) on the box for a change. The first poll reveals the secret nonce;
// the administrator sees the request only after that. A too-early poll is
// an *APIError with Code [CodeSlowDown] and RetryAfter set; after the one
// approved answer the box answers 404. A server with another certificate than
// at the start gets no request; the error is [ErrPairingFingerprintMismatch].
func (c *Client) PollPairing(ctx context.Context, p *Pairing, wait time.Duration) (PairingResult, error) {
	path, err := pairingRoute(p)
	if err != nil {
		return PairingResult{}, err
	}
	q := url.Values{"client_nonce": {hex.EncodeToString(p.clientNonce)}}
	if secs := int(wait / time.Second); secs > 0 {
		q.Set("wait", strconv.Itoa(min(secs, 30)))
	}
	r := request{method: http.MethodGet, path: path, query: q}
	resp, err := c.sendPairing(ctx, p, r)
	if err != nil {
		return PairingResult{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	return decodeBody[PairingResult](c, resp, r)
}

// CancelPairing withdraws a pending pairing. It checks the certificate as
// [Client.PollPairing] does.
func (c *Client) CancelPairing(ctx context.Context, p *Pairing) error {
	path, err := pairingRoute(p)
	if err != nil {
		return err
	}
	resp, err := c.sendPairing(ctx, p, request{method: http.MethodDelete, path: path, body: []byte("{}")})
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// PairingCode is the six-digit code both sides of a pairing compute: the
// asking client from the nonces and the certificate it saw, the box from
// the same inputs. A program that answers pairings itself computes the
// code with this function too, so both sides share one formula.
func PairingCode(nonce, clientNonce, fingerprint []byte) string {
	return pairingcode.Binding{
		BoxNonce:    nonce,
		ClientNonce: clientNonce,
		Certificate: fingerprint,
	}.Code()
}
