// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/receiver"
)

// The live run against a test CCU on which any action is allowed: failures
// are induced over SSH and the connection must notice and recover each of
// them. It needs
//
//	HMRPC_LIVE_CCU   the CCU's host
//	HMRPC_LIVE_SSH   the SSH target that may stop and start its services
//	                 (root@<host>)
//	HMRPC_LIVE_CRED  optional: a file with CCU_USER= and CCU_PASS= lines
//
// and runs with `make ccu-live`. It changes the CCU's state: it registers
// callbacks, stops and starts rfd, ReGaHss and the CUxD add-on, restarts
// HMIPServer, inserts firewall rules it removes again. Never point it at a
// CCU in use.

// liveNames are the interfaces of the main live connection. Restarting
// HMIPServer takes HmIP-RF and VirtualDevices alike and leaves BidCos-RF
// (phase "HMIPServer restarted").
var liveNames = []string{"HmIP-RF", "BidCos-RF", "VirtualDevices"}

// liveEnv is the configuration of the live run.
type liveEnv struct {
	host, ssh  string
	user, pass string
}

func liveSetup(t *testing.T) liveEnv {
	t.Helper()
	env := liveEnv{host: os.Getenv("HMRPC_LIVE_CCU"), ssh: os.Getenv("HMRPC_LIVE_SSH")}
	if env.host == "" || env.ssh == "" {
		t.Skip("HMRPC_LIVE_CCU and HMRPC_LIVE_SSH not set")
	}
	if path := os.Getenv("HMRPC_LIVE_CRED"); path != "" {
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
				env.user = v
			case "CCU_PASS":
				env.pass = v
			}
		}
	}
	return env
}

// sh runs a command on the CCU over SSH.
func (e liveEnv) sh(t *testing.T, cmd string) {
	t.Helper()
	t.Logf("ssh: %s", cmd)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", e.ssh, cmd).CombinedOutput() //nolint:gosec // developer-supplied target
	if err != nil {
		t.Fatalf("ssh %q: %v\n%s", cmd, err, out)
	}
}

// liveWatch logs every event and lets a phase wait for one.
type liveWatch struct {
	t      *testing.T
	mu     sync.Mutex
	events []Event
}

func (w *liveWatch) Notify(e Event) {
	w.mu.Lock()
	w.events = append(w.events, e)
	w.mu.Unlock()
	w.t.Logf("%s event %T %s", time.Now().Format("15:04:05.000"), e, describe(e))
}

func describe(e Event) string {
	switch v := e.(type) {
	case StateChanged:
		return fmt.Sprintf("%s %s→%s %s", v.Interface, v.From, v.To, v.Reason)
	case ConnectionLost:
		return v.Interface + " " + v.Reason
	case PongMissed:
		return fmt.Sprintf("%s missed=%d", v.Interface, v.Missed)
	case RecoveryStageChanged:
		return fmt.Sprintf("%s attempt=%d %s", v.Interface, v.Attempt, v.Stage)
	case RecoveryAttempted:
		return fmt.Sprintf("%s attempt=%d %s: %v next=%s", v.Interface, v.Attempt, v.Stage, v.Err, v.NextDelay)
	case RecoveryCompleted:
		return fmt.Sprintf("%s attempts=%d in %s", v.Interface, v.Attempts, v.Duration.Round(time.Millisecond))
	case ReGaLivenessChanged:
		return fmt.Sprintf("alive=%v %s", v.Alive, v.Reason)
	case ReadinessChanged:
		return fmt.Sprintf("%s %s", v.Phase, v.Reason)
	default:
		return fmt.Sprintf("%+v", e)
	}
}

func (w *liveWatch) mark() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.events)
}

// waitFor waits until an event after mark satisfies pred.
func (w *liveWatch) waitFor(t *testing.T, mark int, d time.Duration, what string, pred func(Event) bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		w.mu.Lock()
		for _, e := range w.events[mark:] {
			if pred(e) {
				w.mu.Unlock()
				return
			}
		}
		w.mu.Unlock()
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("no %s within %s", what, d)
}

// none fails when an event after mark satisfies pred.
func (w *liveWatch) none(t *testing.T, mark int, what string, pred func(Event) bool) {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range w.events[mark:] {
		if pred(e) {
			t.Fatalf("unexpected %s: %s", what, describe(e))
		}
	}
}

// timeline logs, relative to start, the events after mark that tell what
// the connection saw: missed PONGs, losses, recovery attempts and stages,
// completions.
func (w *liveWatch) timeline(t *testing.T, mark int, start time.Time) {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range w.events[mark:] {
		var at time.Time
		switch v := e.(type) {
		case PongMissed:
			at = v.Time
		case ConnectionLost:
			at = v.Time
		case RecoveryStageChanged:
			at = v.Time
		case RecoveryAttempted:
			at = v.Time
		case RecoveryCompleted:
			at = v.Time
		default:
			continue
		}
		t.Logf("timeline +%s %T %s", at.Sub(start).Round(100*time.Millisecond), e, describe(e))
	}
}

func lostOn(iface string) func(Event) bool {
	return func(e Event) bool { l, ok := e.(ConnectionLost); return ok && l.Interface == iface }
}

func recoveredOn(iface string) func(Event) bool {
	return func(e Event) bool { r, ok := e.(RecoveryCompleted); return ok && r.Interface == iface }
}

func anyLost(e Event) bool { _, ok := e.(ConnectionLost); return ok }

func livePolicy() Policy {
	return Policy{
		Supervision: SupervisionPolicy{
			CheckInterval:        5 * time.Second,
			CallbackFreshness:    60 * time.Second,
			MissedPongs:          3,
			ReGaLivenessInterval: 5 * time.Second,
		},
		Recovery: RecoveryPolicy{
			MaxAttempts:    -1,
			InitialBackoff: 2 * time.Second,
			MaxBackoff:     20 * time.Second,
		},
	}
}

func liveConnection(t *testing.T, env liveEnv, name string, pol Policy) (*Connection, *liveWatch, *receiver.Receiver) {
	t.Helper()
	r, err := receiver.New(receiver.Config{XMLRPC: &receiver.Listen{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	w := &liveWatch{t: t}
	cfg := Config{
		Name:       name,
		Host:       env.host,
		Interfaces: []Interface{{Name: "HmIP-RF"}, {Name: "BidCos-RF"}, {Name: "VirtualDevices"}},
		Receiver:   r,
		Handler:    callback.Unimplemented{},
		Watcher:    w,
		Policy:     pol,
	}
	if env.user != "" {
		cfg.Credentials = &Credentials{Username: env.user, Password: env.pass}
	}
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
	for _, n := range liveNames {
		w.waitFor(t, 0, 2*time.Minute, n+" connected", func(e Event) bool {
			s, ok := e.(StateChanged)
			return ok && s.Interface == n && s.To == StateConnected
		})
	}
	return c, w, r
}

// firewall rejects the CCU's callbacks to r, or removes that rule.
func firewall(t *testing.T, env liveEnv, r *receiver.Receiver, on bool) {
	t.Helper()
	me := r.AdvertisedHost(context.Background(), env.host)
	op := "-D"
	if on {
		op = "-I"
	}
	env.sh(t, fmt.Sprintf("iptables %s OUTPUT -p tcp -d %s --dport %d -j REJECT --reject-with tcp-reset", op, me, r.XMLRPCAddr().Port()))
}

func TestConnectionLiveInducedFailures(t *testing.T) {
	env := liveSetup(t)
	c, w, r := liveConnection(t, env, "hmrpclive", livePolicy())
	check := livePolicy().Supervision.CheckInterval

	t.Run("baseline", func(t *testing.T) {
		m := w.mark()
		time.Sleep(4 * check)
		w.none(t, m, "connection loss on a healthy CCU", anyLost)
		w.none(t, m, "missed PONG on a healthy CCU", func(e Event) bool { _, ok := e.(PongMissed); return ok })
		for _, n := range liveNames {
			w.waitFor(t, m, time.Second, n+" PONG", func(e Event) bool { p, ok := e.(PongReceived); return ok && p.Interface == n })
		}
	})

	t.Run("callbacks dropped by the firewall", func(t *testing.T) {
		m := w.mark()
		firewall(t, env, r, true)
		removed := false
		defer func() {
			if !removed {
				firewall(t, env, r, false)
			}
		}()
		for _, n := range liveNames {
			w.waitFor(t, m, 2*time.Minute, n+" loss", lostOn(n))
		}
		firewall(t, env, r, false)
		removed = true
		for _, n := range liveNames {
			w.waitFor(t, m, 3*time.Minute, n+" recovery", recoveredOn(n))
		}
		settle(t, c, w, check)
	})

	t.Run("rfd stopped and started", func(t *testing.T) {
		m := w.mark()
		env.sh(t, "/etc/init.d/S61rfd stop")
		started := false
		defer func() {
			if !started {
				env.sh(t, "/etc/init.d/S61rfd start")
			}
		}()
		w.waitFor(t, m, 2*time.Minute, "BidCos-RF loss", lostOn("BidCos-RF"))
		env.sh(t, "/etc/init.d/S61rfd start")
		started = true
		w.waitFor(t, m, 4*time.Minute, "BidCos-RF recovery", recoveredOn("BidCos-RF"))
		w.none(t, m, "HmIP-RF loss while rfd was down", lostOn("HmIP-RF"))
		w.none(t, m, "VirtualDevices loss while rfd was down", lostOn("VirtualDevices"))
		settle(t, c, w, check)
	})

	t.Run("HMIPServer restarted", func(t *testing.T) {
		m := w.mark()
		start := time.Now()
		env.sh(t, "/etc/init.d/S62HMServer restart")
		t.Logf("restart command returned after %s", time.Since(start).Round(time.Millisecond))
		for _, n := range []string{"HmIP-RF", "VirtualDevices"} {
			w.waitFor(t, m, 3*time.Minute, n+" loss", lostOn(n))
		}
		for _, n := range []string{"HmIP-RF", "VirtualDevices"} {
			w.waitFor(t, m, 6*time.Minute, n+" recovery", recoveredOn(n))
		}
		w.none(t, m, "BidCos-RF loss while HMIPServer restarted", lostOn("BidCos-RF"))
		w.timeline(t, m, start)
		settle(t, c, w, check)
	})

	t.Run("ReGaHss stopped and started", func(t *testing.T) {
		m := w.mark()
		// Stopped and started apart, so the dead verdict lasts long enough
		// to be observed whatever the restart's own timing.
		env.sh(t, "/etc/init.d/S70ReGaHss stop")
		started := false
		defer func() {
			if !started {
				env.sh(t, "/etc/init.d/S70ReGaHss start")
			}
		}()
		w.waitFor(t, m, 2*time.Minute, "ReGa reported dead", func(e Event) bool {
			l, ok := e.(ReGaLivenessChanged)
			return ok && !l.Alive
		})
		env.sh(t, "/etc/init.d/S70ReGaHss start")
		started = true
		w.waitFor(t, m, 6*time.Minute, "ReGa reported alive", func(e Event) bool {
			l, ok := e.(ReGaLivenessChanged)
			return ok && l.Alive
		})
		settle(t, c, w, check)
	})
}

// settle asserts that every interface is connected and stays so for three
// check intervals with its PONGs answered.
func settle(t *testing.T, c *Connection, w *liveWatch, check time.Duration) {
	t.Helper()
	settleWith(t, c, w, check, 0)
}

// settleWith is settle tolerating up to lateTolerated missed PONGs in a row
// per interface, below the loss threshold.
func settleWith(t *testing.T, c *Connection, w *liveWatch, check time.Duration, lateTolerated int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	for {
		all := true
		for _, s := range c.States() {
			all = all && s == StateConnected
		}
		if all {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not all connected: %v", c.States())
		}
		time.Sleep(time.Second)
	}
	m := w.mark()
	time.Sleep(3*check + time.Second)
	w.none(t, m, "loss after recovery", anyLost)
	w.none(t, m, "missed PONG after recovery", func(e Event) bool { p, ok := e.(PongMissed); return ok && p.Missed > lateTolerated })
}

// The negative control of the live run: with the PONG check off, the same
// firewall goes unnoticed.
func TestConnectionLiveFirewallUnnoticedWithoutSupervision(t *testing.T) {
	env := liveSetup(t)
	pol := livePolicy()
	pol.Supervision.MissedPongs = -1
	pol.Supervision.DisableInterfaceListProbe = true
	_, w, r := liveConnection(t, env, "hmrpcliveoff", pol)
	m := w.mark()
	firewall(t, env, r, true)
	defer firewall(t, env, r, false)
	time.Sleep(6 * pol.Supervision.CheckInterval)
	w.none(t, m, "connection loss with supervision off", anyLost)
}
