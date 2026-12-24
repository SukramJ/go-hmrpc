// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"

	"sukramj.dev/go-hmrpc/occulited"
)

const controlToken = "ctl-0123456789"

// noticeBox holds the notices of one add-on behind its control token, as
// the box does: a notice is posted or replaced by id, listed in posting
// order, and cleared; any other credential is refused with 401.
func noticeBox(t *testing.T) *box {
	t.Helper()
	var mu sync.Mutex
	var order []string
	held := map[string]occulited.Notice{}
	authorized := func(w http.ResponseWriter, r *http.Request) bool {
		if r.Header.Get("Authorization") != "Bearer "+controlToken {
			writeJSON(w, http.StatusUnauthorized, `{"error":"unauthenticated","message":"control token required"}`)
			return false
		}
		return true
	}
	const one = "/api/system/v1/addon-notices/health.mqtt"
	return newBox(t, map[string]http.HandlerFunc{
		"GET /api/system/v1/addon-notices": func(w http.ResponseWriter, r *http.Request) {
			if !authorized(w, r) {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			list := occulited.NoticeList{Addon: "test-addon", Max: 20}
			for _, id := range order {
				list.Notices = append(list.Notices, held[id])
			}
			writeJSON(w, http.StatusOK, mustJSON(t, list))
		},
		"PUT " + one: func(w http.ResponseWriter, r *http.Request) {
			if !authorized(w, r) {
				return
			}
			var n occulited.Notice
			_ = json.NewDecoder(r.Body).Decode(&n)
			n.ID = "health.mqtt"
			mu.Lock()
			defer mu.Unlock()
			if _, ok := held[n.ID]; !ok {
				order = append(order, n.ID)
			}
			held[n.ID] = n
			writeJSON(w, http.StatusOK, mustJSON(t, n))
		},
		"DELETE " + one: func(w http.ResponseWriter, r *http.Request) {
			if !authorized(w, r) {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if _, ok := held["health.mqtt"]; !ok {
				writeJSON(w, http.StatusNotFound, `{"error":"unknown-notice"}`)
				return
			}
			delete(held, "health.mqtt")
			order = nil
			writeJSON(w, http.StatusOK, `{"ok":true}`)
		},
	})
}

// TestAddonNoticesRoundTrip pins the notice calls: a notice is posted,
// read back, replaced and cleared with the add-on's control token, and
// clearing one the add-on does not hold is a 404.
func TestAddonNoticesRoundTrip(t *testing.T) {
	t.Parallel()
	b := noticeBox(t)
	// The client's own token is an API token; the notice calls must not
	// send it.
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()

	n := occulited.Notice{
		ID: "health.mqtt", Severity: occulited.NoticeWarning,
		Title: occulited.NoticeText{DE: "MQTT eingeschränkt", EN: "MQTT degraded"},
	}
	if err := c.PutAddonNotice(ctx, controlToken, n); err != nil {
		t.Fatalf("PutAddonNotice: %v", err)
	}
	if r := b.last(t); r.body != `{"severity":"warning","title":{"de":"MQTT eingeschränkt","en":"MQTT degraded"}}` {
		t.Errorf("notice body %s", r.body)
	}
	list, err := c.AddonNotices(ctx, controlToken)
	if err != nil {
		t.Fatalf("AddonNotices: %v", err)
	}
	if list.Addon != "test-addon" || list.Max != 20 || len(list.Notices) != 1 ||
		list.Notices[0].ID != n.ID || list.Notices[0].Severity != n.Severity || list.Notices[0].Title != n.Title {
		t.Errorf("list = %+v, want the one notice as posted", list)
	}

	n.Severity = occulited.NoticeError
	if err := c.PutAddonNotice(ctx, controlToken, n); err != nil {
		t.Fatalf("replacing PutAddonNotice: %v", err)
	}
	if list, err := c.AddonNotices(ctx, controlToken); err != nil || len(list.Notices) != 1 || list.Notices[0].Severity != occulited.NoticeError {
		t.Errorf("box holds %+v, want the one notice replaced", list)
	}

	if err := c.DeleteAddonNotice(ctx, controlToken, n.ID); err != nil {
		t.Fatalf("DeleteAddonNotice: %v", err)
	}
	var apiErr *occulited.APIError
	if err := c.DeleteAddonNotice(ctx, controlToken, n.ID); !errors.As(err, &apiErr) || apiErr.Status != http.StatusNotFound {
		t.Errorf("second delete: %v, want a 404", err)
	}
}

// TestAddonNoticesCarryTheControlTokenOnly pins the credential: every
// notice call carries the control token it is given in place of the
// client's own, and an API token does not open the notices.
func TestAddonNoticesCarryTheControlTokenOnly(t *testing.T) {
	t.Parallel()
	b := noticeBox(t)
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()
	if _, err := c.AddonNotices(ctx, controlToken); err != nil {
		t.Fatal(err)
	}
	if r := b.last(t); r.auth != "Bearer "+controlToken {
		t.Errorf("auth %q, want the control token only", r.auth)
	}
	var apiErr *occulited.APIError
	if _, err := c.AddonNotices(ctx, testToken); !errors.As(err, &apiErr) || apiErr.Status != http.StatusUnauthorized {
		t.Errorf("listing with an API token: %v, want a 401", err)
	}
}
