// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"

	"sukramj.dev/go-hmrpc/occulited"
)

// TestRedirectsStayOnTheBox: a request carries a credential, in a header or in
// its body, so a redirect to another host, or to another port of the same one,
// is not followed by any call.
func TestRedirectsStayOnTheBox(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect} {
		for name, host := range map[string]string{"other port": "127.0.0.1", "other name": "localhost"} {
			t.Run(http.StatusText(status)+" "+name, func(t *testing.T) {
				t.Parallel()
				var elsewhere atomic.Int64
				other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					elsewhere.Add(1)
					writeJSON(w, http.StatusOK, `{}`)
				}))
				t.Cleanup(other.Close)
				target, err := url.Parse(other.URL)
				if err != nil {
					t.Fatal(err)
				}
				target.Host = host + ":" + target.Port()
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, target.String()+r.URL.RequestURI(), status)
				}))
				t.Cleanup(srv.Close)
				c := newClient(t, srv.URL, testToken)
				ctx := context.Background()

				_, callErr := c.Health(ctx)
				_, loginErr := c.Login(ctx, "someone", "a password")
				_, restoreErr := c.ApplyRestore(ctx, occulited.RestoreApplyRequest{File: "f", Key: "a key"})
				streamErr := waitKind(t, openEvents(t, c, occulited.EventsOptions{}), occulited.KindClosed).Err
				for call, err := range map[string]error{"call": callErr, "login": loginErr, "restore": restoreErr, "stream": streamErr} {
					if apiErr, ok := errors.AsType[*occulited.APIError](err); !ok || apiErr.Status != status {
						t.Errorf("%s = %v, want the %d as an APIError", call, err, status)
					}
				}
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL()+"/api", http.NoBody)
				if err != nil {
					t.Fatal(err)
				}
				resp, err := c.HTTPClient().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				_ = resp.Body.Close()
				if resp.StatusCode != status {
					t.Errorf("HTTPClient answered %d, want the %d itself", resp.StatusCode, status)
				}
				if n := elsewhere.Load(); n != 0 {
					t.Errorf("%d requests followed the redirect", n)
				}
			})
		}
	}
}

func TestRedirectOnTheSameServerIsFollowed(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{
		"GET /api/meta/v1/version": func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/moved", http.StatusFound)
		},
		"GET /moved": answer(http.StatusOK, liteVersion),
	})
	if _, err := newClient(t, b.URL(), testToken).MetaVersion(context.Background()); err != nil {
		t.Errorf("a redirect on the box itself: %v", err)
	}
}
