// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver_test

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"

	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/receiver"
)

// TestSecretSegmentRoutesOnlyThatPath: the route answers on its segment
// and neither on its name nor on the bare root, although it is the only
// one; Deregister by name removes it.
func TestSecretSegmentRoutesOnlyThatPath(t *testing.T) {
	const secret = "s3gment_of-its-own"
	r := start(t, receiver.Config{XMLRPC: local()})
	if err := r.Register("ccu1", callback.Unimplemented{}, receiver.WithSecretSegment(secret)); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]int{
		"/RPC2/" + secret: http.StatusOK,
		"/RPC2/ccu1":      http.StatusNotFound,
		"/":               http.StatusNotFound,
	} {
		if code := post(t, r, path); code != want {
			t.Errorf("%s: status %d, want %d", path, code, want)
		}
	}
	if got := r.Stats().XMLRPCRoutes; !slices.Equal(got, []string{"ccu1"}) {
		t.Errorf("routes = %q", got)
	}
	for name, segment := range map[string]string{"ccu2": secret, "ccu3": "ccu1", secret: ""} {
		var opts []receiver.RouteOption
		if segment != "" {
			opts = append(opts, receiver.WithSecretSegment(segment))
		}
		if err := r.Register(name, callback.Unimplemented{}, opts...); !errors.Is(err, receiver.ErrRouteExists) {
			t.Errorf("route %s on a taken segment: %v, want ErrRouteExists", name, err)
		}
	}
	err := r.Register("ccu4", callback.Unimplemented{}, receiver.WithSecretSegment("not/valid"))
	if !errors.Is(err, receiver.ErrInvalidName) || strings.Contains(err.Error(), "not/valid") {
		t.Errorf("invalid segment: %v, want ErrInvalidName without the value", err)
	}
	r.Deregister("ccu1")
	if code := post(t, r, "/RPC2/"+secret); code != http.StatusNotFound {
		t.Errorf("after Deregister: status %d, want 404", code)
	}
}
