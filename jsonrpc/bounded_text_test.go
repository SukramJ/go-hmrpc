// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
)

// An error text ends in a log that keeps it, so it does not grow with the answer
// it is about.
func TestErrorsStayShortWhateverTheAnswerHolds(t *testing.T) {
	t.Parallel()
	const maxText = 2048
	long := strings.Repeat("7", 1<<20)
	ctx := context.Background()
	for name, tc := range map[string]struct {
		body string
		call func(*Client) error
	}{
		"error object": {
			`{"error":{"code":200,"message":"` + long + `","data":"` + long + `"}}`,
			func(c *Client) error { return c.Call(ctx, "m", nil, nil) },
		},
		"error code": {
			`{"error":{"code":` + long + `}}`,
			func(c *Client) error { return c.Call(ctx, "m", nil, nil) },
		},
		"number": {
			`{"result":` + long + `}`,
			func(c *Client) error { var n int; return c.Call(ctx, "m", nil, &n) },
		},
		"flag": {
			`{"result":"` + long + `"}`,
			func(c *Client) error { _, err := c.GetAuthEnabled(ctx); return err },
		},
		"client id": {
			`{"result":{"client":"` + long + `"}}`,
			func(c *Client) error { _, err := c.SubscribeValueChanges(ctx, ValueChangeOptions{}); return err },
		},
		"script output": {
			`{"result":"` + long + `"}`,
			func(c *Client) error { var n int; return c.RunScriptJSON(ctx, "", &n) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, tc.body) }))
			defer srv.Close()
			c, _ := NewClient(srv.URL)
			err := tc.call(c)
			if err == nil {
				t.Fatal("no error")
			}
			if n := len(err.Error()); n > maxText {
				t.Errorf("error text of %d bytes: %.100s...", n, err)
			}
			if je, ok := errors.AsType[*Error](err); ok && len(je.Message) != len(long) {
				t.Errorf("Message has %d bytes, want it as received", len(je.Message))
			}
		})
	}
}

func TestRejectedLoginStaysShortInErrorAndLog(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, map[string]func(envelope) any{"Session.login": func(envelope) any {
		return response{Error: &wireError{Code: 501, Message: strings.Repeat("x", 1<<20)}}
	}})
	defer srv.Close()
	var log bytes.Buffer
	c, _ := NewClient(srv.URL, WithCredentials("u", "p"), WithLogger(slog.New(slog.NewTextHandler(&log, nil))))
	err := c.Login(context.Background())
	if !errors.Is(err, hmrpc.ErrAuthFailure) || len(err.Error()) > 2048 || log.Len() > 2048 {
		t.Errorf("error of %d bytes, log of %d", len(err.Error()), log.Len())
	}
}

// The type of a decode error stays, for a caller that looks at it.
func TestDecodeErrorsKeepTheirType(t *testing.T) {
	t.Parallel()
	var n int
	err := decodeCause(json.Unmarshal([]byte(`"abc"`), &n))
	if te, ok := errors.AsType[*json.UnmarshalTypeError](err); !ok || te.Value != "string" {
		t.Errorf("%T %v", err, err)
	}
	other := errors.New("other")
	if decodeCause(other) != other { //nolint:errorlint // the same error, not one that matches it
		t.Error("another error was changed")
	}
}
