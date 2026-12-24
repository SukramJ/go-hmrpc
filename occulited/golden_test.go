// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"sukramj.dev/go-hmrpc/hmrpctest"
	"sukramj.dev/go-hmrpc/occulited"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// TestGoldenLiteBoxReplays serves the answers captured from an openccu-lite
// box and decodes each through the client: every read the capture made
// must decode without error, and every request the client sends must be
// the captured one.
func TestGoldenLiteBoxReplays(t *testing.T) {
	all, err := hmrpctest.Exchanges()
	if err != nil {
		t.Fatal(err)
	}
	byRoute := map[string]hmrpctest.Exchange{}
	for i := range all {
		e := all[i]
		if e.Protocol != "occulited" {
			continue
		}
		if e.Error != "" {
			t.Fatalf("%s was captured failing: %s", e.Name, e.Error)
		}
		byRoute[e.Method] = e
	}
	if len(byRoute) == 0 {
		t.Fatal("no openccu-lite fixtures")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		e, ok := byRoute[r.Method+" "+r.URL.Path]
		if !ok {
			http.Error(w, "no fixture", http.StatusNotFound)
			return
		}
		body, _ := io.ReadAll(r.Body)
		if want, _ := e.Request(); !bytes.Equal(body, want) {
			t.Errorf("%s: request\n got %s\nwant %s", e.Name, body, want)
		}
		resp, _ := e.Response()
		if e.ContentType != "" {
			w.Header().Set("Content-Type", e.ContentType)
		}
		w.WriteHeader(e.Status)
		_, _ = w.Write(resp)
	}))
	defer srv.Close()
	c, err := occulited.New(occulited.Config{BaseURL: srv.URL, Token: "token"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	check := func(name string, err error) {
		t.Helper()
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	d, err := c.Detect(ctx)
	check("detect", err)
	if d.Kind != occulited.DetectLite {
		t.Errorf("detect kind = %v", d.Kind)
	}
	_, err = c.AuthState(ctx)
	check("auth_state", err)
	_, err = c.Health(ctx)
	check("health", err)
	_, err = c.Status(ctx)
	check("status", err)
	_, err = c.Time(ctx)
	check("time", err)
	_, err = c.SystemUpdate(ctx)
	check("system_update", err)
	_, err = c.BackupTargets(ctx)
	check("backup_targets", err)
	_, err = c.ServiceMessages(ctx)
	check("service_messages", err)
	_, err = c.Groups(ctx)
	check("groups", err)
	_, err = c.GroupTypes(ctx)
	check("group_types", err)
	_, err = c.UPnP(ctx)
	check("upnp", err)
	_, err = c.Snapshot(ctx)
	check("snapshot", err)
	_, err = c.Objects(ctx, occulited.ObjectsQuery{})
	check("objects", err)
	_, err = c.Enums(ctx)
	check("enums", err)
	_, err = c.State(ctx, occulited.StateQuery{Limit: 25})
	check("state", err)
	ifaces, err := c.Interfaces(ctx)
	check("interfaces", err)
	if len(ifaces) == 0 {
		t.Fatal("no interfaces decoded")
	}
	for _, in := range ifaces {
		if radio := in.Name == "BidCos-RF" || in.Name == "HmIP-RF" || in.Name == "VirtualDevices"; radio && in.IsAddon() {
			t.Errorf("captured radio interface %s decoded with add-on marker %q", in.Name, in.Addon)
		}
		xc, err := xmlrpc.NewClient(c.XMLRPCURL(in.Name), xmlrpc.WithHTTPClient(c.HTTPClient()), xmlrpc.WithResponseLimit(64<<20))
		if err != nil {
			t.Fatal(err)
		}
		_, err = xc.Call(ctx, "listDevices")
		check(in.Name+" listDevices", err)
		e, ok := byRoute["POST /api/rpc/v1/paramsets/"+in.Name]
		if !ok {
			continue
		}
		req, _ := e.Request()
		var q struct {
			Addresses []string `json:"addresses"`
			Paramset  string   `json:"paramset"`
		}
		if err := json.Unmarshal(req, &q); err != nil {
			t.Fatal(err)
		}
		pd, err := c.ParamsetDescriptions(ctx, in.Name, q.Addresses, q.Paramset)
		check(in.Name+" paramset descriptions", err)
		if len(pd.Paramsets)+len(pd.Errors) == 0 {
			t.Errorf("%s: no paramset descriptions decoded", in.Name)
		}
	}
}
