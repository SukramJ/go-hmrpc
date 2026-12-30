// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// cancelAfter returns h, which ends the run once it has answered n requests.
func cancelAfter(h http.Handler, n int, cancel context.CancelFunc) http.Handler {
	var mu sync.Mutex
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		h.ServeHTTP(w, req)
		mu.Lock()
		defer mu.Unlock()
		n--
		if n == 0 {
			cancel()
		}
	})
}

func (f *fakeProcess) registered() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.reg)
}

// A registration left behind keeps the process calling an address nobody
// listens on.
func TestRunThatEndsAfterInitRemovesItsRegistration(t *testing.T) {
	for name, round := range map[string]func(*run, cbTarget){
		"callback": func(r *run, tgt cbTarget) { r.callbackRound(tgt, "127.0.0.1", "xmlrpc") },
		"half":     func(r *run, tgt cbTarget) { r.probeHalf(tgt, "127.0.0.1", newFakeProcess().inv) },
		"two URLs": func(r *run, tgt cbTarget) { r.probeTwoURLs(tgt, "127.0.0.1", newFakeProcess().inv) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFakeProcess()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			srv := httptest.NewServer(cancelAfter(xmlrpc.NewServer(f.mux()), 1, cancel))
			defer srv.Close()
			r := newRun()
			r.ctx = ctx
			round(r, cbTarget{iface: "HmIP-RF", url: srv.URL + "/"})
			f.mu.Lock()
			inits := 0
			for _, m := range f.methods {
				if m == "init" {
					inits++
				}
			}
			f.mu.Unlock()
			if inits < 2 || f.registered() != 0 {
				t.Errorf("%d init calls, %d registrations left", inits, f.registered())
			}
		})
	}
}

func TestRunThatEndsDuringTheCUxDWritesSwitchesOff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := newRun()
	r.ctx = ctx
	var sent []value.Value
	ctl := func(ctx context.Context, _ string, p ...value.Value) (*Exchange, error) {
		if err := ctx.Err(); err != nil {
			return &Exchange{}, err
		}
		sent = append(sent, p[2])
		cancel()
		return &Exchange{}, nil
	}
	r.cuxdWrites(cbTarget{iface: "CUxD", bin: true}, ctl, &cbRecorder{r: r})
	if want := []value.Value{value.Bool(true), value.Bool(false)}; !slices.Equal(sent, want) {
		t.Errorf("sent %v, want %v", sent, want)
	}
}

func TestRunThatEndsAfterTheSwitchOnSwitchesOffAtOnce(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var sent []value.Value
	m := hmrpc.NewMux()
	m.Handle("getValue", func(context.Context, []value.Value) (value.Value, error) { return value.Bool(false), nil })
	m.Handle("setValue", func(_ context.Context, p []value.Value) (value.Value, error) {
		sent = append(sent, p[2])
		return value.String(""), nil
	})
	srv := httptest.NewServer(cancelAfter(xmlrpc.NewServer(m), 2, cancel)) // getValue, setValue on
	defer srv.Close()
	r := newRun()
	r.ctx = ctx
	start := time.Now()
	r.writeSwitch(srv.URL)
	srv.Close()
	if want := []value.Value{value.Bool(true), value.Bool(false)}; !slices.Equal(sent, want) {
		t.Errorf("sent %v, want %v", sent, want)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("off after %v", d)
	}
}

func TestRunThatEndsLogsOut(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var methods []string
	srv := httptest.NewServer(cancelAfter(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var call struct {
			Method string `json:"method"`
		}
		_ = json.NewDecoder(req.Body).Decode(&call)
		methods = append(methods, call.Method)
		_, _ = io.WriteString(w, `{"result":"SeSsIoN123"}`)
	}), 2, cancel)) // login, first call
	r := newRun()
	r.ctx, r.user, r.pass = ctx, "u", "p"
	r.json(srv.URL)
	srv.Close()
	if !slices.Contains(methods, "Session.logout") {
		t.Errorf("sent %v, want a logout", methods)
	}
}

func TestInterruptEndsTheRun(t *testing.T) {
	ctx, cancel := runContext()
	defer cancel()
	self, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if err := self.Signal(os.Interrupt); err != nil {
		t.Skipf("no interrupt on this system: %v", err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the context outlived the interrupt")
	}
}
