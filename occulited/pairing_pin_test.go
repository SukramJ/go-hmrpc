// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/occulited"
)

// certificate makes a self-signed certificate for the loopback address.
func certificate(t *testing.T, serial int64) *tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "box"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

// swapBox is a pairing box over TLS whose certificate can change between two
// connections. It counts the requests it is sent.
type swapBox struct {
	srv      *httptest.Server
	cert     atomic.Pointer[tls.Certificate]
	requests atomic.Int64
	// answer, when set, answers the polls in place of the pairing box.
	answer atomic.Pointer[http.HandlerFunc]
}

func newSwapBox(t *testing.T) *swapBox {
	t.Helper()
	b := &swapBox{}
	b.cert.Store(certificate(t, 1))
	pb := &pairingBox{t: t, fingerprint: func() string { return occulited.Fingerprint(b.cert.Load().Leaf) }}
	b.srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.requests.Add(1)
		if h := b.answer.Load(); h != nil {
			(*h)(w, r)
			return
		}
		pb.handler(w, r)
	}))
	b.srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	b.srv.TLS = &tls.Config{MinVersion: tls.VersionTLS12, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{*b.cert.Load()}}, nil
	}}
	b.srv.StartTLS()
	t.Cleanup(b.srv.Close)
	return b
}

// swap serves cert from now on and ends the connections made so far.
func (b *swapBox) swap(cert *tls.Certificate) {
	b.cert.Store(cert)
	b.srv.CloseClientConnections()
}

func startPairing(t *testing.T, c *occulited.Client) *occulited.Pairing {
	t.Helper()
	p, err := c.StartPairing(context.Background(), occulited.PairingRequest{App: "test-app", Access: occulited.PairingAccessRead})
	if err != nil {
		t.Fatalf("StartPairing: %v", err)
	}
	return p
}

// TestPairingStaysWithItsCertificate: the code binds the certificate the start
// saw, so the poll and the cancel, which carry the pairing's secrets, talk to
// that certificate or not at all, however the client itself judges
// certificates.
func TestPairingStaysWithItsCertificate(t *testing.T) {
	t.Parallel()
	for name, config := range map[string]func(fingerprint string) occulited.Config{
		"unverified client": func(string) occulited.Config { return occulited.Config{InsecureSkipVerify: true} },
		"pinned client":     func(fp string) occulited.Config { return occulited.Config{TLSFingerprint: fp} },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := newSwapBox(t)
			first := b.cert.Load()
			cfg := config(occulited.Fingerprint(first.Leaf))
			cfg.BaseURL = b.srv.URL
			c, err := occulited.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			p := startPairing(t, c)

			other := certificate(t, 2)
			b.swap(other)
			sent := b.requests.Load()
			_, pollErr := c.PollPairing(ctx, p, 0)
			for call, err := range map[string]error{"PollPairing": pollErr, "CancelPairing": c.CancelPairing(ctx, p)} {
				if !errors.Is(err, occulited.ErrPairingFingerprintMismatch) {
					t.Errorf("%s = %v, want ErrPairingFingerprintMismatch", call, err)
				}
				if got, ok := occulited.FingerprintOf(err); !ok || got != occulited.Fingerprint(other.Leaf) {
					t.Errorf("%s: presented fingerprint %q %v", call, got, ok)
				}
			}
			if got := b.requests.Load(); got != sent {
				t.Errorf("%d requests reached the other certificate", got-sent)
			}

			// A new connection to the certificate of the start goes on.
			b.swap(first)
			if res, err := c.PollPairing(ctx, p, 0); err != nil || res.State != occulited.PairingPending {
				t.Errorf("poll after the certificate is back = %+v, %v", res, err)
			}
			if err := c.CancelPairing(ctx, p); err != nil {
				t.Errorf("cancel after the certificate is back: %v", err)
			}
		})
	}
}

// TestPairingPollsFollowNoRedirectOverTLS: a redirect would take the pairing's
// secrets to a server whose certificate, if it has one, the code does not bind.
func TestPairingPollsFollowNoRedirectOverTLS(t *testing.T) {
	t.Parallel()
	var elsewhere atomic.Int64
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		elsewhere.Add(1)
		writeJSON(w, http.StatusOK, `{"state":"pending"}`)
	}))
	t.Cleanup(plain.Close)
	b := newSwapBox(t)
	c, err := occulited.New(occulited.Config{BaseURL: b.srv.URL, InsecureSkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	p := startPairing(t, c)
	redirect := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, plain.URL+r.URL.RequestURI(), http.StatusTemporaryRedirect)
	})
	b.answer.Store(&redirect)
	_, pollErr := c.PollPairing(context.Background(), p, 0)
	for call, err := range map[string]error{"PollPairing": pollErr, "CancelPairing": c.CancelPairing(context.Background(), p)} {
		if apiErr, ok := errors.AsType[*occulited.APIError](err); !ok || apiErr.Status != http.StatusTemporaryRedirect {
			t.Errorf("%s = %v, want the 307 as an APIError", call, err)
		}
	}
	if n := elsewhere.Load(); n != 0 {
		t.Errorf("%d requests followed the redirect", n)
	}
}
