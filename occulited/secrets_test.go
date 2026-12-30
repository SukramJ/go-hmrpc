// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"sukramj.dev/go-hmrpc/occulited"
)

// TestFormattingMasksCredentials: a value that holds a credential can be
// printed and logged without showing it, while its JSON form, which goes to
// the box or comes from it, keeps it.
func TestFormattingMasksCredentials(t *testing.T) {
	t.Parallel()
	const secret = "0123456789abcdef0123456789abcdef"
	cfg := occulited.Config{BaseURL: "http://box", Token: secret}
	client, err := occulited.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	login := occulited.LoginResult{SID: secret, User: "box"}
	result := occulited.PairingResult{Token: secret, State: "box"}
	restore := occulited.RestoreApplyRequest{Key: secret, File: "box"}
	for name, v := range map[string]any{ // any: every kind of value a caller may print.
		"Config": cfg, "*Config": &cfg, "Client": client, "LoginResult": login,
		"PairingResult": result, "RestoreApplyRequest": restore,
	} {
		var text, js bytes.Buffer
		slog.New(slog.NewTextHandler(&text, nil)).Info("m", slog.Any("v", v))
		slog.New(slog.NewJSONHandler(&js, nil)).Info("m", slog.Any("v", v))
		out := []string{
			text.String(), js.String(), fmt.Sprintf("%v", v), fmt.Sprintf("%+v", v),
			fmt.Sprintf("%#v", v), fmt.Sprintf("%s", v), fmt.Sprintf("%q", v), fmt.Sprintf("%d", v),
		}
		for _, s := range out {
			if strings.Contains(s, secret) {
				t.Errorf("%s shows its credential: %s", name, s)
			}
		}
		if name != "Client" && !strings.Contains(out[3], "box") {
			t.Errorf("%s hides its other fields: %s", name, out[3])
		}
	}
	for _, v := range []any{login, result, restore} { // any: json.Marshal's own parameter.
		if raw, err := json.Marshal(v); err != nil || !strings.Contains(string(raw), secret) {
			t.Errorf("%T lost its credential in JSON: %s %v", v, raw, err)
		}
	}
	if s := fmt.Sprintf("%+v", occulited.Config{BaseURL: "http://box"}); strings.Contains(s, "redacted") {
		t.Errorf("an empty token reads as a set one: %s", s)
	}
}

// TestPairingSecretsStayOutOfTexts: the poll secret and the nonce of a pending
// pairing appear neither in the printed pairing nor in a failed poll's error.
func TestPairingSecretsStayOutOfTexts(t *testing.T) {
	t.Parallel()
	pb := &pairingBox{t: t, fingerprint: func() string { return "" }}
	b := newBox(t, map[string]http.HandlerFunc{"POST /api/auth/v1/pairing/request": pb.handler})
	c := newClient(t, b.URL(), "")
	p := startPairing(t, c)
	if s := fmt.Sprintf("%+v", p); strings.Contains(s, pairingPoll) || !strings.Contains(s, p.Code) {
		t.Errorf("printed pairing: %s", s)
	}
	b.srv.Close()
	_, err := c.PollPairing(context.Background(), p, 0)
	if err == nil {
		t.Fatal("poll of a closed box succeeded")
	}
	if s := err.Error(); strings.Contains(s, "client_nonce") || !strings.Contains(s, "/pairing/request/") {
		t.Errorf("error of the failed poll: %s", s)
	}
}
