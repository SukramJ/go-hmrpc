// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpctest_test

import (
	"bufio"
	"net"
	"os"
	"strings"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/hmrpctest"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

var targets = []struct {
	name string
	proc hmrpc.Process
	port string
	path string
}{
	{"BidCoS-RF", hmrpc.ProcBidCosRF, "2001", "/"},
	{"HmIP-RF", hmrpc.ProcHmIPRF, "2010", "/"},
	{"VirtualDevices", hmrpc.ProcVirtualDevices, "9292", "/groups"},
}

// TestConformanceAgainstTheFixtures runs the suite against the captured
// answers, through this module's XML-RPC client.
func TestConformanceAgainstTheFixtures(t *testing.T) {
	for _, tg := range targets {
		t.Run(tg.name, func(t *testing.T) {
			srv, err := hmrpctest.NewFixtureServer(tg.name)
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Close()
			c, err := xmlrpc.NewClient(srv.URL, xmlrpc.WithResponseLimit(64<<20))
			if err != nil {
				t.Fatal(err)
			}
			hmrpctest.Conformance(t, c, tg.proc)
		})
	}
}

// TestConformanceLive runs the suite read-only against a live CCU when
// HMRPC_LIVE_CCU names its host and HMRPC_LIVE_CRED a file with CCU_USER=
// and CCU_PASS= lines (make conformance-live).
func TestConformanceLive(t *testing.T) {
	host := os.Getenv("HMRPC_LIVE_CCU")
	if host == "" {
		t.Skip("HMRPC_LIVE_CCU not set")
	}
	user, pass := liveCred(t, os.Getenv("HMRPC_LIVE_CRED"))
	if user == "" {
		t.Fatal("HMRPC_LIVE_CRED names no file with CCU_USER and CCU_PASS")
	}
	for _, tg := range targets {
		t.Run(tg.name, func(t *testing.T) {
			c, err := xmlrpc.NewClient("http://"+net.JoinHostPort(host, tg.port)+tg.path,
				xmlrpc.WithBasicAuth(user, pass), xmlrpc.WithInterface(tg.name), xmlrpc.WithResponseLimit(64<<20))
			if err != nil {
				t.Fatal(err)
			}
			hmrpctest.Conformance(t, c, tg.proc)
		})
	}
}

func liveCred(t *testing.T, path string) (user, pass string) {
	t.Helper()
	if path == "" {
		return "", ""
	}
	f, err := os.Open(path) //nolint:gosec // a developer-supplied path
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		k, v, _ := strings.Cut(strings.TrimSpace(sc.Text()), "=")
		v = strings.Trim(v, `"'`)
		switch k {
		case "CCU_USER":
			user = v
		case "CCU_PASS":
			pass = v
		}
	}
	return user, pass
}

func TestFixtureServerRefusesUnknownTargetsAndRequests(t *testing.T) {
	if _, err := hmrpctest.NewFixtureServer("CUxD"); err == nil {
		t.Fatal("a target without fixtures was accepted")
	}
	srv, err := hmrpctest.NewFixtureServer("HmIP-RF")
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	c, _ := xmlrpc.NewClient(srv.URL)
	if _, err := c.Call(t.Context(), "getVersionX"); err == nil {
		t.Fatal("an uncaptured request was answered")
	}
}
