// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

const beyondLatin1 = "Küche € ✓"

func echoServer(t *testing.T, opts ...ServerOption) *httptest.Server {
	t.Helper()
	mux := hmrpc.NewMux()
	mux.Handle("echo", func(_ context.Context, params []value.Value) (value.Value, error) {
		return params[0], nil
	})
	srv := httptest.NewServer(NewServer(mux, opts...))
	t.Cleanup(srv.Close)
	return srv
}

func TestCharacterReferencesCarryRunesBeyondLatin1BothWays(t *testing.T) {
	t.Parallel()
	srv := echoServer(t, WithResponseCharacterReferences())
	c := newClient(t, srv.URL, WithCharacterReferences())
	v, err := c.Call(t.Context(), "echo", value.Struct{Members: []value.Member{{Name: "NAME€", Value: value.String(beyondLatin1)}}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := value.Field[value.String](v, "NAME€")
	if err != nil || string(got) != beyondLatin1 {
		t.Fatalf("echo = %v, %v; want %q", v, err, beyondLatin1)
	}
}

func TestCharacterReferencesAreWrittenAsNumericReferences(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	if err := encodeCall(&b, &MethodCall{Method: "echo", Params: []value.Value{value.String("€")}}, true); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "&#8364;") {
		t.Fatalf("call = %s; want the reference &#8364;", b.String())
	}
}

func TestWithoutCharacterReferencesARuneBeyondLatin1IsRefused(t *testing.T) {
	t.Parallel()
	srv := echoServer(t)
	_, err := newClient(t, srv.URL).Call(t.Context(), "echo", value.String(beyondLatin1))
	if !errors.Is(err, hmrpc.ErrUnencodableString) {
		t.Fatalf("client = %v; want hmrpc.ErrUnencodableString", err)
	}
	// The client may send it; the strict server still cannot answer it.
	_, err = newClient(t, srv.URL, WithCharacterReferences()).Call(t.Context(), "echo", value.String(beyondLatin1))
	if err == nil {
		t.Fatal("a strict server answered a rune beyond ISO-8859-1")
	}
}

func TestServerDropsAnHTTP2StreamWithoutAnAnswer(t *testing.T) {
	t.Parallel()
	mux := hmrpc.NewMux()
	mux.Handle("init", func(context.Context, []value.Value) (value.Value, error) {
		return nil, hmrpc.ErrDropConnection
	})
	srv := httptest.NewUnstartedServer(NewServer(mux))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	c := newClient(t, srv.URL, WithHTTPClient(srv.Client()))
	_, err := c.Call(t.Context(), "init", value.String("x"))
	if err == nil {
		t.Fatal("dropped call answered")
	}
	if !errors.Is(err, hmrpc.ErrNoConnection) {
		t.Fatalf("Call = %v; want a lost connection, not an answer", err)
	}
}
