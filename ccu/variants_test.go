// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/receiver"
	"sukramj.dev/go-hmrpc/value"
)

// cuxdConfig is a configuration with one XML-RPC process and CUxD over
// BIN-RPC.
func cuxdConfig(t *testing.T, h callback.Handler, w Watcher) (*fakeCCU, Config) {
	t.Helper()
	f := newFakeCCU(t, "HmIP-RF")
	f.addBINProc(t, "CUxD")
	return f, testConfig(t, f, newBothReceiver(t), h, w)
}

func TestBINRPCProcessIsAnnouncedTheBINRPCCallbackURL(t *testing.T) {
	f, cfg := cuxdConfig(t, callback.Unimplemented{}, nil)
	c := startConn(t, cfg)
	eventually(t, "CUxD connected", stateIs(c, "CUxD", StateConnected))
	eventually(t, "HmIP-RF connected", stateIs(c, "HmIP-RF", StateConnected))

	wantBin, _ := cfg.Receiver.BINRPCURL("127.0.0.1")
	if got := f.proc("CUxD").registrations(); got[wantBin] != "test-CUxD" || len(got) != 1 {
		t.Fatalf("CUxD registrations = %v, want only %s -> test-CUxD", got, wantBin)
	}
	wantXML, _ := cfg.Receiver.XMLRPCURL("127.0.0.1", "test")
	if got := f.proc("HmIP-RF").registrations(); got[wantXML] != "test-HmIP-RF" {
		t.Fatalf("HmIP-RF registrations = %v, want %s", got, wantXML)
	}
}

func TestBINRPCCallbacksReachTheHandlerAndPongKeepsCUxDConnected(t *testing.T) {
	rec := &recorder{}
	w := &watch{}
	f, cfg := cuxdConfig(t, rec, w)
	c := startConn(t, cfg)
	eventually(t, "CUxD connected", stateIs(c, "CUxD", StateConnected))
	eventually(t, "pings", func() bool { return f.proc("CUxD").count("ping ") >= 5 })

	f.proc("CUxD").sendEvent(t, "CUX4000001:1", "STATE", value.Bool(true))
	eventually(t, "event", func() bool { return slices.Contains(rec.list(), "test-CUxD CUX4000001:1 STATE") })
	if got := eventsOf[PongMissed](w); len(got) != 0 {
		t.Fatalf("PONGs over BIN-RPC were missed: %+v", got)
	}
	for _, e := range rec.list() {
		if strings.Contains(e, "PONG") {
			t.Fatalf("PONG reached the handler: %q", e)
		}
	}
}

func TestBINRPCProcessThatForgotItsRegistrationIsRegisteredAgain(t *testing.T) {
	f, cfg := cuxdConfig(t, callback.Unimplemented{}, nil)
	c := startConn(t, cfg)
	eventually(t, "CUxD connected", stateIs(c, "CUxD", StateConnected))
	inits := f.proc("CUxD").count("init ")
	f.proc("CUxD").forget()
	eventually(t, "re-registered", func() bool {
		return f.proc("CUxD").count("init ") > inits && len(f.proc("CUxD").registrations()) == 1
	})
	eventually(t, "connected again", stateIs(c, "CUxD", StateConnected))
}

func TestCloseDeinitsTheBINRPCProcessAndReleasesItsRoute(t *testing.T) {
	f, cfg := cuxdConfig(t, callback.Unimplemented{}, nil)
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	eventually(t, "CUxD connected", stateIs(c, "CUxD", StateConnected))
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if got := f.proc("CUxD").registrations(); len(got) != 0 {
		t.Fatalf("CUxD still registered after Close: %v", got)
	}
	// The route is free again: a second connection can take the same id.
	c2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c2.Start(t.Context()); err != nil {
		t.Fatalf("route not released: %v", err)
	}
	_ = c2.Close()
}

func TestStartRefusesABINRPCRouteTakenAndLeavesNothingRegistered(t *testing.T) {
	_, cfg := cuxdConfig(t, callback.Unimplemented{}, nil)
	if err := cfg.Receiver.RegisterBINRPC("test-CUxD", callback.Unimplemented{}); err != nil {
		t.Fatal(err)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(t.Context()); err == nil {
		t.Fatal("Start succeeded with the BIN-RPC route taken")
	}
	// The XML-RPC route was not left behind.
	if err := cfg.Receiver.Register("test", callback.Unimplemented{}); err != nil {
		t.Fatalf("XML-RPC route left registered: %v", err)
	}
}

func TestConfigRefusesAProtocolTheReceiverDoesNotListenFor(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	f.addBINProc(t, "CUxD")
	xmlOnly := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, nil)
	if _, err := New(xmlOnly); !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), "BIN-RPC listener") {
		t.Fatalf("CUxD without a BIN-RPC listener: %v", err)
	}

	bad := testConfig(t, f, newBothReceiver(t), callback.Unimplemented{}, nil)
	bad.Interfaces = []Interface{{Name: "CUxD", URL: "xmlrpc_bin://no-port"}}
	if _, err := New(bad); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("xmlrpc_bin URL without a port: %v", err)
	}
}

func TestDefaultURLOfCUxDIsBINRPCOnPort8701(t *testing.T) {
	for _, useTLS := range []bool{false, true} {
		got, ok := DefaultURL("ccu.local", "CUxD", useTLS)
		if !ok || got != "xmlrpc_bin://ccu.local:8701" {
			t.Fatalf("DefaultURL(CUxD, tls=%v) = %q, %v", useTLS, got, ok)
		}
	}
}

// homegearConfig is a Homegear configuration against f's processes: no
// WebUI side.
func homegearConfig(t *testing.T, f *fakeCCU, w Watcher) Config {
	t.Helper()
	cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
	cfg.SystemType = SystemHomegear
	cfg.JSONRPCPort = 0
	return cfg
}

func TestHomegearRegistersWithoutReadinessJSONRPCOrReGa(t *testing.T) {
	f := newFakeCCU(t, "Homegear")
	// A CCU in this state would hold every registration back.
	f.ready.Store(false)
	w := &watch{}
	cfg := homegearConfig(t, f, w)
	cfg.Credentials = &Credentials{Username: "u", Password: "p"}
	cfg.Policy.Supervision.ReGaLivenessInterval = 0 // the default would run on a CCU
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "Homegear", StateConnected))
	eventually(t, "pings", func() bool { return f.proc("Homegear").count("ping ") >= 3 })

	if n := f.webHits.Load(); n != 0 {
		t.Fatalf("a Homegear connection made %d WebUI requests", n)
	}
	if c.JSONRPC() != nil || c.ReGa() != nil {
		t.Fatal("a Homegear connection offers JSON-RPC or ReGa clients")
	}
	if got := eventsOf[ReadinessChanged](w); len(got) != 0 {
		t.Fatalf("readiness reported on Homegear: %+v", got)
	}
	if got, want := w.states("Homegear"), []State{StateRegistering, StateConnected}; !slices.Equal(got[:2], want) {
		t.Fatalf("states = %v, want %v first", got, want)
	}
}

func TestHomegearRecoveryHasNoReadinessStage(t *testing.T) {
	f := newFakeCCU(t, "Homegear")
	f.ready.Store(false)
	w := &watch{}
	c := startConn(t, homegearConfig(t, f, w))
	eventually(t, "connected", stateIs(c, "Homegear", StateConnected))
	f.proc("Homegear").forget()
	eventually(t, "recovered", func() bool { return len(eventsOf[RecoveryCompleted](w)) > 0 })
	for _, s := range eventsOf[RecoveryStageChanged](w) {
		if s.Stage == StageReadiness {
			t.Fatalf("recovery entered the readiness stage on Homegear: %+v", s)
		}
	}
	if n := f.webHits.Load(); n != 0 {
		t.Fatalf("recovery made %d WebUI requests", n)
	}
}

func TestHomegearConfigRefusesWebUIPortsAndDefaultsToPort2001(t *testing.T) {
	f := newFakeCCU(t, "Homegear")
	cfg := homegearConfig(t, f, nil)
	cfg.ReGaPort = 8181
	if _, err := New(cfg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("ReGaPort on Homegear: %v", err)
	}
	if got := DefaultHomegearURL("hg", false); got != "http://hg:2001/" {
		t.Fatalf("DefaultHomegearURL = %q", got)
	}
	if got := DefaultHomegearURL("hg", true); got != "https://hg:2002/" {
		t.Fatalf("DefaultHomegearURL(tls) = %q", got)
	}

	cfg = homegearConfig(t, f, nil)
	cfg.Interfaces = []Interface{{Name: "Homegear"}}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got := c.ifaces()[0].url; got != "http://"+cfg.Host+":2001/" {
		t.Fatalf("Homegear interface URL = %q", got)
	}
	if SystemHomegear.String() != "homegear" {
		t.Fatalf("String = %q", SystemHomegear.String())
	}
}

func TestStartRefusesAnXMLRPCRouteTakenAndReleasesTheBINRPCRoutes(t *testing.T) {
	_, cfg := cuxdConfig(t, callback.Unimplemented{}, nil)
	if err := cfg.Receiver.Register("test", callback.Unimplemented{}); err != nil {
		t.Fatal(err)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(t.Context()); err == nil {
		t.Fatal("Start succeeded with the XML-RPC route taken")
	}
	if err := cfg.Receiver.RegisterBINRPC("test-CUxD", callback.Unimplemented{}); err != nil {
		t.Fatalf("BIN-RPC route left registered: %v", err)
	}
}

func TestConfigRefusesMalformedBINRPCAddressesAndSharedEndpoints(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	for _, u := range []string{"xmlrpc_bin://ccu:", "xmlrpc_bin://:8701", "xmlrpc_bin://ccu:8701/x", "xmlrpc_bin://ccu:0", "xmlrpc_bin://ccu:99999"} {
		cfg := testConfig(t, f, newBothReceiver(t), callback.Unimplemented{}, nil)
		cfg.Interfaces = []Interface{{Name: "CUxD", URL: u}}
		if _, err := New(cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s accepted: %v", u, err)
		}
	}
	hg := homegearConfig(t, f, nil)
	hg.Interfaces = []Interface{{Name: "Homegear"}, {Name: "Homegear-2"}}
	if _, err := New(hg); !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), "share the endpoint") {
		t.Fatalf("two Homegear interfaces on one endpoint: %v", err)
	}
	hg = homegearConfig(t, f, nil)
	hg.JSONRPCPort = 80
	if _, err := New(hg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("JSONRPCPort on Homegear: %v", err)
	}
}

func TestBINRPCCallbackHostIsRoutedTowardTheBINRPCEndpoint(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	p := f.addBINProc(t, "CUxD")
	// No advertised host: the callback host is the local address routed
	// toward the BIN-RPC endpoint, not toward Config.Host.
	r := startReceiver(t, receiver.Config{XMLRPC: &receiver.Listen{Host: "127.0.0.1"}, BINRPC: &receiver.Listen{Host: "127.0.0.1"}})
	cfg := testConfig(t, f, r, callback.Unimplemented{}, nil)
	cfg.Host = "ccu.invalid"
	cfg.JSONRPCPort = 0
	cfg.SystemType = SystemHomegear // no WebUI on ccu.invalid
	cfg.Interfaces = []Interface{{Name: "CUxD", URL: p.url()}}
	c := startConn(t, cfg)
	eventually(t, "CUxD connected", stateIs(c, "CUxD", StateConnected))
}

func TestStartReleasesEarlierBINRPCRoutesWhenALaterOneIsTaken(t *testing.T) {
	f := newFakeCCU(t)
	f.addBINProc(t, "CUxD")
	f.addBINProc(t, "Zeta")
	cfg := testConfig(t, f, newBothReceiver(t), callback.Unimplemented{}, nil)
	if err := cfg.Receiver.RegisterBINRPC("test-Zeta", callback.Unimplemented{}); err != nil {
		t.Fatal(err)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(t.Context()); err == nil {
		t.Fatal("Start succeeded with a BIN-RPC route taken")
	}
	if err := cfg.Receiver.RegisterBINRPC("test-CUxD", callback.Unimplemented{}); err != nil {
		t.Fatalf("earlier BIN-RPC route left registered: %v", err)
	}
}
