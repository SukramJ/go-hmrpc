// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"sukramj.dev/go-hmrpc/hmrpctest"
	"sukramj.dev/go-hmrpc/jsonrpc"
)

// TestGoldenSessionReplays replays the captured JSON-RPC session: the
// server answers each method with the CCU's captured bytes, and the client
// must send byte for byte the captured request (the pseudonymised session
// id included, since login hands it out) and reach the captured outcome.
func TestGoldenSessionReplays(t *testing.T) {
	all, err := hmrpctest.Exchanges()
	if err != nil {
		t.Fatal(err)
	}
	byMethod := map[string]hmrpctest.Exchange{}
	var order []hmrpctest.Exchange
	for _, e := range all {
		if e.Protocol != "jsonrpc" {
			continue
		}
		if _, dup := byMethod[e.Method]; dup {
			t.Fatalf("two fixtures for %s", e.Method)
		}
		byMethod[e.Method] = e
		order = append(order, e)
	}
	for _, m := range []string{"Session.login", "Session.logout"} {
		if _, ok := byMethod[m]; !ok {
			t.Fatalf("no %s fixture", m)
		}
	}

	var mu sync.Mutex
	var mismatches []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var env struct {
			Method string `json:"method"`
		}
		_ = json.Unmarshal(body, &env)
		e, ok := byMethod[env.Method]
		if !ok {
			http.Error(w, "no fixture", http.StatusNotFound)
			return
		}
		want, _ := e.Request()
		if !bytes.Equal(body, want) {
			mu.Lock()
			mismatches = append(mismatches, fmt.Sprintf("%s:\n got %s\nwant %s", e.Method, body, want))
			mu.Unlock()
		}
		resp, _ := e.Response()
		w.Header().Set("Content-Type", e.ContentType)
		w.WriteHeader(e.Status)
		_, _ = w.Write(resp)
	}))
	defer srv.Close()

	ctx := context.Background()
	c, err := jsonrpc.NewClient(srv.URL, jsonrpc.WithCredentials("user", "password"))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Login(ctx); err != nil {
		t.Fatalf("login: %v", err)
	}
	for _, e := range order {
		if e.Method == "Session.login" || e.Method == "Session.logout" {
			continue
		}
		req, _ := e.Request()
		var env struct {
			Params jsonrpc.Params `json:"params"`
		}
		if err := json.Unmarshal(req, &env); err != nil {
			t.Fatalf("%s request: %v", e.Name, err)
		}
		delete(env.Params, "_session_id_")
		var out any
		err := c.Call(ctx, e.Method, env.Params, &out)
		if got := jsonOutcome(err); got != e.Error {
			t.Errorf("%s: outcome %q, captured %q (err %v)", e.Name, got, e.Error, err)
		}
		if err == nil && out == nil && e.Method != "Session.logout" {
			t.Errorf("%s: no result decoded", e.Name)
		}
	}
	if err := c.Logout(ctx); err != nil {
		t.Fatalf("logout: %v", err)
	}
	for _, m := range mismatches {
		t.Error(m)
	}
}

func jsonOutcome(err error) string {
	if err == nil {
		return ""
	}
	if je, ok := errors.AsType[*jsonrpc.Error](err); ok {
		return fmt.Sprintf("json-rpc error %d", je.Code)
	}
	return "error"
}
