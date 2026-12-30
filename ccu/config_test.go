// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"crypto/tls"
	"errors"
	"strings"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/receiver"
	"sukramj.dev/go-hmrpc/reliability"
)

func TestDefaultURL(t *testing.T) {
	cases := []struct {
		iface string
		tls   bool
		want  string
	}{
		{"HmIP-RF", false, "http://ccu:2010/"},
		{"hmip-rf", true, "https://ccu:42010/"},
		{"BidCos-RF", false, "http://ccu:2001/"},
		{"BidCos-RF", true, "https://ccu:42001/"},
		{"BidCos-Wired", false, "http://ccu:2000/"},
		{"BidCos-Wired", true, "https://ccu:42000/"},
		{"VirtualDevices", false, "http://ccu:9292/groups"},
		{"VirtualDevices", true, "https://ccu:49292/groups"},
	}
	for _, c := range cases {
		got, ok := DefaultURL("ccu", c.iface, c.tls)
		if !ok || got != c.want {
			t.Errorf("DefaultURL(%q, tls=%v) = %q, %v; want %q", c.iface, c.tls, got, ok, c.want)
		}
	}
	for _, iface := range []string{"HmIP-Wired", ""} {
		if _, ok := DefaultURL("ccu", iface, false); ok {
			t.Errorf("DefaultURL(%q) has a default", iface)
		}
	}
	if got, _ := DefaultURL("fd00::1", "HmIP-RF", false); got != "http://[fd00::1]:2010/" {
		t.Errorf("IPv6 = %q", got)
	}
}

func TestDefaultInterfaceID(t *testing.T) {
	cases := []struct{ inst, name, iface, want string }{
		{"", "", "HmIP-RF", "HmIP-RF"},
		{"", "ccu1", "HmIP-RF", "ccu1-HmIP-RF"},
		{"box", "ccu1", "HmIP-RF", "box-ccu1-HmIP-RF"},
		{"ccu1", "ccu1", "HmIP-RF", "ccu1-HmIP-RF"},
	}
	for _, c := range cases {
		if got := DefaultInterfaceID(c.inst, c.name, c.iface); got != c.want {
			t.Errorf("DefaultInterfaceID(%q, %q, %q) = %q, want %q", c.inst, c.name, c.iface, got, c.want)
		}
	}
}

func TestConfigValidation(t *testing.T) {
	r, err := receiver.New(receiver.Config{XMLRPC: &receiver.Listen{Host: "127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	valid := func() Config {
		return Config{
			Name: "c", Host: "ccu", Receiver: r, Handler: callback.Unimplemented{},
			Interfaces: []Interface{{Name: "HmIP-RF"}},
		}
	}
	cases := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{"system type", func(c *Config) { c.SystemType = 9 }, "system type unknown"},
		{"name", func(c *Config) { c.Name = "a/b" }, "name"},
		{"host", func(c *Config) { c.Host = "" }, "no host"},
		{"host with path", func(c *Config) { c.Host = "ccu/x" }, "bare host"},
		{"receiver", func(c *Config) { c.Receiver = nil }, "no receiver"},
		{"handler", func(c *Config) { c.Handler = nil }, "no handler"},
		{"no interfaces", func(c *Config) { c.Interfaces = nil }, "no interfaces"},
		{"unnamed", func(c *Config) { c.Interfaces = []Interface{{}} }, "without a name"},
		{"duplicate", func(c *Config) { c.Interfaces = []Interface{{Name: "HmIP-RF"}, {Name: "hmip-rf"}} }, "listed twice"},
		{"no default", func(c *Config) { c.Interfaces = []Interface{{Name: "HmIP-Wired"}} }, "no default endpoint"},
		{"bad url", func(c *Config) { c.Interfaces = []Interface{{Name: "CUxD", URL: "ftp://ccu:8701"}} }, "neither an http(s) nor an xmlrpc_bin URL"},
		{"empty id", func(c *Config) { c.InterfaceID = func(_, _, _ string) string { return "" } }, "empty interface id"},
		{"same id", func(c *Config) {
			c.Interfaces = []Interface{{Name: "HmIP-RF"}, {Name: "BidCos-RF"}}
			c.InterfaceID = func(_, _, _ string) string { return "x" }
		}, "built twice"},
	}
	for _, tc := range cases {
		cfg := valid()
		tc.mutate(&cfg)
		_, err := New(cfg)
		if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want ErrInvalidConfig containing %q", tc.name, err, tc.want)
		}
	}
	c, err := New(valid())
	if err != nil {
		t.Fatalf("valid config: %v", err)
	}
	if c.Name() != "c" {
		t.Fatalf("Name = %q", c.Name())
	}
	if id, _ := c.InterfaceID("HmIP-RF"); id != "c-HmIP-RF" {
		t.Fatalf("InterfaceID = %q", id)
	}
	if _, err := c.InterfaceID("x"); !errors.Is(err, ErrUnknownInterface) {
		t.Fatalf("InterfaceID(x) = %v", err)
	}
	if err := c.Reconnect("x"); !errors.Is(err, ErrUnknownInterface) {
		t.Fatalf("Reconnect(x) = %v", err)
	}
	if _, err := c.Caller("x"); !errors.Is(err, ErrUnknownInterface) {
		t.Fatalf("Caller(x) = %v", err)
	}
	if _, err := c.State("x"); !errors.Is(err, ErrUnknownInterface) {
		t.Fatalf("State(x) = %v", err)
	}
	if c.JSONRPC() == nil || c.ReGa() == nil {
		t.Fatal("clients missing")
	}
	// Close before Start sends nothing and stops.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if s, _ := c.State("HmIP-RF"); s != StateStopped {
		t.Fatalf("state = %s", s)
	}
}

func TestEndpointsFollowTLS(t *testing.T) {
	cfg := Config{Host: "ccu"}
	if got := cfg.webURL(); got != "http://ccu" {
		t.Errorf("webURL = %q", got)
	}
	if got := cfg.regaURL(); got != "http://ccu:8181/tclrega.exe" {
		t.Errorf("regaURL = %q", got)
	}
	cfg.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	if got := cfg.webURL(); got != "https://ccu" {
		t.Errorf("webURL = %q", got)
	}
	if got := cfg.regaURL(); got != "https://ccu:48181/tclrega.exe" {
		t.Errorf("regaURL = %q", got)
	}
	cfg = Config{Host: "fd00::1", ReGaPort: 1}
	if got := cfg.webURL(); got != "http://[fd00::1]" {
		t.Errorf("webURL = %q", got)
	}
	if got := cfg.regaURL(); got != "http://[fd00::1]:1/tclrega.exe" {
		t.Errorf("regaURL = %q", got)
	}
	cfg.JSONRPCPort = 8080
	if got := cfg.webURL(); got != "http://[fd00::1]:8080" {
		t.Errorf("webURL = %q", got)
	}
}

func TestPolicyDefaults(t *testing.T) {
	got := Policy{}.withDefaults()
	want := DefaultPolicy()
	if got.Readiness != want.Readiness || got.Supervision != want.Supervision ||
		got.Recovery != want.Recovery || got.DeinitTimeout != want.DeinitTimeout || got.CallTimeout != want.CallTimeout {
		t.Fatalf("withDefaults = %+v", got)
	}
	if !got.Calls.Coalesce || got.Calls.Breaker != reliability.DefaultPolicy().Breaker {
		t.Fatalf("calls policy = %+v", got.Calls)
	}
	// Explicit values and switch-offs survive.
	p := Policy{
		Supervision: SupervisionPolicy{MissedPongs: -1, ReGaLivenessInterval: -1},
		Recovery:    RecoveryPolicy{MaxAttempts: -1, Jitter: -1, Cooldown: -1},
		Calls:       reliability.Policy{Coalesce: true},
	}.withDefaults()
	if p.Supervision.MissedPongs != -1 || p.Supervision.ReGaLivenessInterval != -1 ||
		p.Recovery.MaxAttempts != -1 || p.Recovery.Jitter != -1 || p.Recovery.Cooldown != -1 {
		t.Fatalf("switch-offs lost: %+v", p)
	}
	if p.Calls.Breaker != (reliability.BreakerConfig{}) {
		t.Fatalf("a set calls policy was replaced: %+v", p.Calls)
	}
}

func TestBackoff(t *testing.T) {
	p := RecoveryPolicy{InitialBackoff: 2 * time.Second, MaxBackoff: 120 * time.Second, Jitter: -1}
	want := []time.Duration{2, 4, 8, 16, 32, 64, 120, 120}
	for i, w := range want {
		if got := backoff(p, i+1); got != w*time.Second {
			t.Errorf("backoff(%d) = %s, want %s", i+1, got, w*time.Second)
		}
	}
	p.Jitter = 0.2
	for range 100 {
		if d := backoff(p, 1); d < 1600*time.Millisecond || d > 2400*time.Millisecond {
			t.Fatalf("jittered backoff %s outside ±20 %%", d)
		}
	}
}

func TestEnumStrings(t *testing.T) {
	for s, want := range map[State]string{
		StateIdle: "idle", StateWaitingForCCU: "waiting_for_ccu", StateRegistering: "registering",
		StateConnected: "connected", StateReconnecting: "reconnecting", StateFailed: "failed",
		StateStopped: "stopped", 99: "unknown",
	} {
		if s.String() != want {
			t.Errorf("State(%d) = %q", s, s.String())
		}
	}
	for s, want := range map[Stage]string{
		StageReadiness: "readiness", StageProbe: "probe", StageCooldown: "cooldown",
		StageRegister: "register", StageAfterReconnect: "after_reconnect", 0: "unknown",
	} {
		if s.String() != want {
			t.Errorf("Stage(%d) = %q", s, s.String())
		}
	}
	for p, want := range map[ReadinessPhase]string{
		ReadinessWaiting: "waiting", ReadinessReady: "ready", ReadinessTimedOut: "timed_out", 0: "unknown",
	} {
		if p.String() != want {
			t.Errorf("Phase(%d) = %q", p, p.String())
		}
	}
	if SystemCCU.String() != "ccu" {
		t.Error("SystemCCU")
	}
	var got Event
	WatcherFunc(func(e Event) { got = e }).Notify(StateChanged{Base: Base{Name: "n"}})
	if got.Connection() != "n" {
		t.Error("WatcherFunc")
	}
}

// TestConfigErrorsHideTheUserinfoOfAURL: the errors of New end in logs.
func TestConfigErrorsHideTheUserinfoOfAURL(t *testing.T) {
	r, err := receiver.New(receiver.Config{XMLRPC: &receiver.Listen{Host: "127.0.0.1"}, BINRPC: &receiver.Listen{Host: "127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	const user, pass = "someuser", "s3cret/@x"
	for name, mutate := range map[string]func(*Config){
		"host":       func(c *Config) { c.Host = user + ":" + pass + "@ccu" },
		"scheme":     func(c *Config) { c.Interfaces[0].URL = "ftp://" + user + ":" + pass + "@ccu:2010/" },
		"unparsable": func(c *Config) { c.Interfaces[0].URL = "http://" + user + ":" + pass + "@ccu:x/%zz" },
		"no scheme":  func(c *Config) { c.Interfaces[0].URL = user + ":" + pass + "@ccu" },
		"bin-rpc":    func(c *Config) { c.Interfaces[0].URL = "xmlrpc_bin://" + user + ":" + pass + "@ccu:8701" },
		"shared twice": func(c *Config) {
			u := "http://" + user + ":s3cret@ccu:2010/"
			c.Interfaces = []Interface{{Name: "HmIP-RF", URL: u}, {Name: "BidCos-RF", URL: u}}
		},
	} {
		cfg := Config{Name: "c", Host: "ccu", Receiver: r, Handler: callback.Unimplemented{}, Interfaces: []Interface{{Name: "HmIP-RF"}}}
		mutate(&cfg)
		_, err := New(cfg)
		if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), "ccu") {
			t.Errorf("%s: err = %v, want ErrInvalidConfig naming the host", name, err)
			continue
		}
		if strings.Contains(err.Error(), user) || strings.Contains(err.Error(), "s3cret") {
			t.Errorf("%s: the error shows the userinfo: %v", name, err)
		}
	}
}
