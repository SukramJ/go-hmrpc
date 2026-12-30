// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package httpx

import (
	"errors"
	"net/http"
	"strings"
	"testing"
)

func TestParseEndpointErrorsDoNotRepeatTheURL(t *testing.T) {
	for raw, want := range map[string]string{
		"htp://user:pa55@ccu/":     `scheme is "htp"`,
		"http://user:pa55%zz@ccu/": "does not parse",
		"http://user:pa55/@ccu:x/": "does not parse",
		"user:pa55@ccu":            "names no host",
		"ccu:8181":                 "names no host",
		"":                         "names no host",
	} {
		u, err := ParseEndpoint(raw)
		if err == nil {
			t.Errorf("%q accepted as %v", raw, u)
			continue
		}
		if !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "pa55") {
			t.Errorf("%q: %v, want %q and no password", raw, err, want)
		}
	}
	if u, err := ParseEndpoint("https://u:p@ccu:48181/x"); err != nil || u.Host != "ccu:48181" {
		t.Errorf("%v, %v", u, err)
	}
}

func TestWithoutRedirectsKeepsThePolicyAndTheClientOfTheConsumer(t *testing.T) {
	plain := &http.Client{}
	if own := WithoutRedirects(plain); own == plain || !errors.Is(own.CheckRedirect(nil, nil), http.ErrUseLastResponse) {
		t.Error("the copy follows redirects")
	}
	if plain.CheckRedirect != nil {
		t.Error("the consumer's client was changed")
	}
	called := false
	set := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { called = true; return nil }}
	if err := WithoutRedirects(set).CheckRedirect(nil, nil); err != nil || !called {
		t.Errorf("the consumer's policy was replaced: %v", err)
	}
}
