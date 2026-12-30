// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/occulited"
)

const upnpDocument = `<?xml version="1.0"?>
<root xmlns="urn:schemas-upnp-org:device-1-0"><specVersion><major>1</major><minor>0</minor></specVersion>
<device><deviceType>urn:schemas-upnp-org:device:Basic:1</deviceType><friendlyName>box</friendlyName>
<manufacturer>openccu-lite</manufacturer><modelName>openccu-lite</modelName><modelDescription>openccu-lite</modelDescription>
<serialNumber>3014F711A0001F</serialNumber><UDN>uuid:upnp-BasicDevice-1_0-3014F711A0001F</UDN></device></root>`

func TestUPnPReadsTheDeviceDescription(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{
		"GET /upnp/basic_dev.cgi": func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "" {
				t.Errorf("the open description received a credential")
			}
			w.Header().Set("Content-Type", "text/xml")
			_, _ = io.WriteString(w, upnpDocument)
		},
	})
	d, err := newClient(t, b.URL(), testToken).UPnP(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if d.SerialNumber != "3014F711A0001F" || d.ModelName != "openccu-lite" || d.FriendlyName != "box" ||
		d.UDN != "uuid:upnp-BasicDevice-1_0-3014F711A0001F" {
		t.Errorf("device %+v", d)
	}
}

func TestUPnPRefusals(t *testing.T) {
	t.Parallel()
	b := newBox(t, nil)
	_, err := newClient(t, b.URL(), "").UPnP(context.Background())
	var apiErr *occulited.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusNotFound {
		t.Errorf("missing description: %v", err)
	}
	b.handle("GET /upnp/basic_dev.cgi", answer(http.StatusOK, "<html>not xml"))
	if _, err := newClient(t, b.URL(), "").UPnP(context.Background()); !errors.Is(err, occulited.ErrProtocol) {
		t.Errorf("broken description: %v", err)
	}
	srv := httptest.NewServer(http.NotFoundHandler())
	u := srv.URL
	srv.Close()
	if _, err := newClient(t, u, "").UPnP(context.Background()); !errors.Is(err, hmrpc.ErrNoConnection) {
		t.Errorf("unreachable box: %v", err)
	}
}

func TestParseUPnPRefusesBrokenDocuments(t *testing.T) {
	t.Parallel()
	for _, doc := range []string{
		"<html>not xml",
		`<root xmlns="urn:schemas-upnp-org:device-1-0"><device><modelName>openccu-lite</modelName></device></root>`,
	} {
		if _, err := occulited.ParseUPnP(strings.NewReader(doc)); !errors.Is(err, occulited.ErrProtocol) {
			t.Errorf("%q: %v", doc, err)
		}
	}
}
