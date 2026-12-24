// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/receiver"
	"sukramj.dev/go-hmrpc/value"
)

// liveStart starts cfg against a live system and waits until every
// interface in names is connected.
func liveStart(t *testing.T, cfg Config, names ...string) (*Connection, *liveWatch) {
	t.Helper()
	w := &liveWatch{t: t}
	cfg.Watcher = w
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	for _, n := range names {
		w.waitFor(t, 0, 2*time.Minute, n+" connected", func(e Event) bool {
			s, ok := e.(StateChanged)
			return ok && s.Interface == n && s.To == StateConnected
		})
	}
	return c, w
}

func liveReceiver(t *testing.T, rc receiver.Config) *receiver.Receiver {
	t.Helper()
	r, err := receiver.New(rc)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

// firewallPort rejects the CCU's connections to port on this host, or
// removes that rule.
func firewallPort(t *testing.T, env liveEnv, r *receiver.Receiver, port uint16, on bool) {
	t.Helper()
	me := r.AdvertisedHost(context.Background(), env.host)
	op := "-D"
	if on {
		op = "-I"
	}
	env.sh(t, fmt.Sprintf("iptables %s OUTPUT -p tcp -d %s --dport %d -j REJECT --reject-with tcp-reset", op, me, port))
}

// CUxD on the test CCU: registered over BIN-RPC beside HmIP-RF over
// XML-RPC, supervised by its PONG, and recovered after the add-on is
// stopped or its callbacks are dropped. Needs the CUxD add-on installed.
func TestConnectionLiveCUxD(t *testing.T) {
	env := liveSetup(t)
	r := liveReceiver(t, receiver.Config{XMLRPC: &receiver.Listen{}, BINRPC: &receiver.Listen{}})
	pol := livePolicy()
	cfg := Config{
		Name:       "hmrpclivecuxd",
		Host:       env.host,
		Interfaces: []Interface{{Name: "HmIP-RF"}, {Name: "CUxD"}},
		Receiver:   r,
		Handler:    callback.Unimplemented{},
		Policy:     pol,
	}
	if env.user != "" {
		cfg.Credentials = &Credentials{Username: env.user, Password: env.pass}
	}
	c, w := liveStart(t, cfg, "HmIP-RF", "CUxD")
	check := pol.Supervision.CheckInterval

	t.Run("baseline", func(t *testing.T) {
		m := w.mark()
		time.Sleep(4 * check)
		w.none(t, m, "connection loss on a healthy CCU", anyLost)
		w.none(t, m, "missed PONG from CUxD", func(e Event) bool { p, ok := e.(PongMissed); return ok && p.Interface == "CUxD" })
	})

	t.Run("BIN-RPC callbacks dropped by the firewall", func(t *testing.T) {
		m := w.mark()
		firewallPort(t, env, r, r.BINRPCAddr().Port(), true)
		removed := false
		defer func() {
			if !removed {
				firewallPort(t, env, r, r.BINRPCAddr().Port(), false)
			}
		}()
		w.waitFor(t, m, 2*time.Minute, "CUxD loss", lostOn("CUxD"))
		firewallPort(t, env, r, r.BINRPCAddr().Port(), false)
		removed = true
		w.waitFor(t, m, 3*time.Minute, "CUxD recovery", recoveredOn("CUxD"))
		w.none(t, m, "HmIP-RF loss while only BIN-RPC was dropped", lostOn("HmIP-RF"))
		// After this recovery CUxD was seen to answer one ping's PONG later
		// than the check interval (one run in three); one late PONG stays
		// below the loss threshold, a second in a row fails the phase.
		settleWith(t, c, w, check, 1)
	})

	t.Run("CUxD stopped and started", func(t *testing.T) {
		m := w.mark()
		env.sh(t, "/usr/local/etc/config/rc.d/cuxdaemon stop")
		started := false
		defer func() {
			if !started {
				env.sh(t, "/usr/local/etc/config/rc.d/cuxdaemon start")
			}
		}()
		w.waitFor(t, m, 2*time.Minute, "CUxD loss", lostOn("CUxD"))
		env.sh(t, "/usr/local/etc/config/rc.d/cuxdaemon start")
		started = true
		w.waitFor(t, m, 4*time.Minute, "CUxD recovery", recoveredOn("CUxD"))
		w.none(t, m, "HmIP-RF loss while CUxD was down", lostOn("HmIP-RF"))
		settle(t, c, w, check)
	})
}

// The negative control of the CUxD run: with the PONG check off, dropping
// CUxD's BIN-RPC callbacks goes unnoticed.
func TestConnectionLiveCUxDFirewallUnnoticedWithoutSupervision(t *testing.T) {
	env := liveSetup(t)
	r := liveReceiver(t, receiver.Config{BINRPC: &receiver.Listen{}})
	pol := livePolicy()
	pol.Supervision.MissedPongs = -1
	pol.Supervision.DisableInterfaceListProbe = true
	_, w := liveStart(t, Config{
		Name: "hmrpclivecuxdoff", Host: env.host, Interfaces: []Interface{{Name: "CUxD"}},
		Receiver: r, Handler: callback.Unimplemented{}, Policy: pol,
	}, "CUxD")
	m := w.mark()
	firewallPort(t, env, r, r.BINRPCAddr().Port(), true)
	defer firewallPort(t, env, r, r.BINRPCAddr().Port(), false)
	time.Sleep(6 * pol.Supervision.CheckInterval)
	w.none(t, m, "connection loss with supervision off", anyLost)
}

// listDevicesRecorder counts the listDevices requests of an interface
// process.
type listDevicesRecorder struct {
	callback.Unimplemented
	n atomic.Int64
}

func (r *listDevicesRecorder) ListDevices(context.Context, string) ([]value.Value, error) {
	r.n.Add(1)
	return nil, nil
}

// A Homegear instance (HMRPC_LIVE_HOMEGEAR=<host>, `make homegear-live`):
// registered without readiness, JSON-RPC or ReGa, kept by its PONG, and
// registered again on request. It changes nothing on the instance but its
// own callback registration.
func TestConnectionLiveHomegear(t *testing.T) {
	host := os.Getenv("HMRPC_LIVE_HOMEGEAR")
	if host == "" {
		t.Skip("HMRPC_LIVE_HOMEGEAR not set")
	}
	r := liveReceiver(t, receiver.Config{XMLRPC: &receiver.Listen{}})
	pol := livePolicy()
	asked := &listDevicesRecorder{}
	c, w := liveStart(t, Config{
		Name: "hmrpclivehg", SystemType: SystemHomegear, Host: host,
		Interfaces: []Interface{{Name: "Homegear"}},
		Receiver:   r, Handler: asked, Policy: pol,
	}, "Homegear")
	check := pol.Supervision.CheckInterval

	t.Run("baseline", func(t *testing.T) {
		m := w.mark()
		time.Sleep(4 * check)
		w.none(t, m, "connection loss", anyLost)
		w.none(t, m, "missed PONG", func(e Event) bool { _, ok := e.(PongMissed); return ok })
		w.none(t, m, "readiness on Homegear", func(e Event) bool { _, ok := e.(ReadinessChanged); return ok })
		if n := asked.n.Load(); n == 0 {
			t.Fatal("Homegear did not ask for listDevices after init")
		}
	})

	t.Run("reconnect on request", func(t *testing.T) {
		m := w.mark()
		if err := c.Reconnect("Homegear"); err != nil {
			t.Fatal(err)
		}
		w.waitFor(t, m, 2*time.Minute, "Homegear recovery", recoveredOn("Homegear"))
		w.none(t, m, "readiness stage on Homegear", func(e Event) bool {
			s, ok := e.(RecoveryStageChanged)
			return ok && s.Stage == StageReadiness
		})
		settle(t, c, w, check)
	})
}
