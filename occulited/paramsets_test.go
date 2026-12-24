// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"

	"sukramj.dev/go-hmrpc/occulited"
)

// TestParamsetDescriptionsSplitsAtTheBoxLimit: a list longer than the
// box's limit goes out in as many requests as needed, each within the
// limit, and the answers merge into one.
func TestParamsetDescriptionsSplitsAtTheBoxLimit(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var sizes []int
	b := newBox(t, map[string]http.HandlerFunc{
		"POST /api/rpc/v1/paramsets/HmIP-RF": func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Addresses []string `json:"addresses"`
				Paramset  string   `json:"paramset"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			sizes = append(sizes, len(req.Addresses))
			mu.Unlock()
			ans := occulited.ParamsetDescriptions{
				Keys:      map[string]string{},
				Paramsets: map[string]map[string]json.RawMessage{"k:" + req.Paramset: {"LEVEL": json.RawMessage(`{"TYPE":"FLOAT"}`)}},
				Errors:    map[string]string{},
			}
			for _, a := range req.Addresses {
				if a == "BAD:1" {
					ans.Errors[a] = "fault -2: Invalid device"
					continue
				}
				ans.Keys[a] = "k:" + req.Paramset
			}
			writeJSON(w, http.StatusOK, mustJSON(t, ans))
		},
	})
	addrs := make([]string, 0, occulited.MaxParamsetAddresses+2)
	for i := range occulited.MaxParamsetAddresses + 1 {
		addrs = append(addrs, fmt.Sprintf("A%05d:1", i))
	}
	addrs = append(addrs, "BAD:1")
	got, err := newClient(t, b.URL(), testToken).ParamsetDescriptions(context.Background(), hmipRF, addrs, "VALUES")
	if err != nil {
		t.Fatal(err)
	}
	if len(sizes) != 2 || sizes[0] != occulited.MaxParamsetAddresses || sizes[1] != 2 {
		t.Errorf("request sizes %v", sizes)
	}
	if len(got.Keys) != occulited.MaxParamsetAddresses+1 || got.Errors["BAD:1"] == "" || len(got.Paramsets["k:VALUES"]) != 1 {
		t.Errorf("merged answer: %d keys, errors %v, paramsets %v", len(got.Keys), got.Errors, got.Paramsets)
	}
}

// TestParamsetDescriptionsTellsAMissingRouteFromAnUnknownInterface: a 404
// with the box's unknown-interface code is that error, any other 404 is a
// box without the route.
func TestParamsetDescriptionsTellsAMissingRouteFromAnUnknownInterface(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{
		"POST /api/rpc/v1/paramsets/Nope": answer(http.StatusNotFound, `{"error":"unknown-interface","message":"no such interface"}`),
	})
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()
	_, err := c.ParamsetDescriptions(ctx, "Nope", []string{"A:1"}, "VALUES")
	var apiErr *occulited.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != occulited.CodeUnknownInterface || errors.Is(err, occulited.ErrNoParamsetRoute) {
		t.Errorf("unknown interface: %v", err)
	}
	if _, err := c.ParamsetDescriptions(ctx, hmipRF, []string{"A:1"}, "VALUES"); !errors.Is(err, occulited.ErrNoParamsetRoute) {
		t.Errorf("box without the route: %v", err)
	}
	if got, err := c.ParamsetDescriptions(ctx, hmipRF, nil, "VALUES"); err != nil || len(got.Keys) != 0 {
		t.Errorf("no addresses: %+v %v", got, err)
	}
}
