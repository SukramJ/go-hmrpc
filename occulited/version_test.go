// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/occulited"
)

const liteVersion = `{"api":"meta","version":1,"format":1,"revision":12,"implementation":"occulited",` +
	`"hmip":{"keyserver_mode":"LOCAL","device_keys":3,"offline_pairing":true},` +
	`"capabilities":{"pairing":true,"state":true,"history":false,"apis":{"meta":1,"rpc":1,"system":1,"auth":1},` +
	`"transports":["xmlrpc"],"limits":{"streams_per_token":2,"streams_total":16,"buffer_seconds":600,"buffer_events":5000},"json_double":true},` +
	`"interfaces":["BidCos-RF","HmIP-RF","VirtualDevices"]}`

func TestDetectLiteBox(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{"GET /api/meta/v1/version": answer(http.StatusOK, liteVersion)})
	c := newClient(t, b.URL(), "")
	d, err := c.Detect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if d.Kind != occulited.DetectLite || d.Version == nil || !d.Pairing || d.Majors["rpc"] != 1 || d.TLSFingerprint != "" {
		t.Errorf("detection %+v", d)
	}
	if d.Version.Capabilities == nil || d.Version.Capabilities.Limits == nil || d.Version.Capabilities.Limits.StreamsPerToken != 2 ||
		len(d.Version.Interfaces) != 3 {
		t.Errorf("capabilities %+v", d.Version.Capabilities)
	}
	v, err := c.MetaVersion(context.Background())
	if err != nil || v.API != "meta" || string(v.Raw) != liteVersion {
		t.Errorf("MetaVersion %+v %v", v, err)
	}
}

func TestMetaVersionRefusesAnotherDocument(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{"GET /api/meta/v1/version": answer(http.StatusOK, `{"api":"system"}`)})
	_, err := newClient(t, b.URL(), "").MetaVersion(context.Background())
	if !errors.Is(err, occulited.ErrProtocol) {
		t.Errorf("MetaVersion of another document: %v", err)
	}
	b.handle("GET /api/meta/v1/version", answer(http.StatusServiceUnavailable, `{"error":"down"}`))
	if _, err := newClient(t, b.URL(), "").MetaVersion(context.Background()); !errors.Is(err, hmrpc.ErrNoConnection) {
		t.Errorf("MetaVersion of a stopped service: %v", err)
	}
}

func TestDetectStartingBox(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{"GET /api/meta/v1/version": func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "5")
		writeJSON(w, http.StatusServiceUnavailable, `{"error":"starting","message":"occulited is starting"}`)
	}})
	d, err := newClient(t, b.URL(), "").Detect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if d.Kind != occulited.DetectLiteNotReady || d.RetryAfter != 5*time.Second {
		t.Errorf("detection %+v", d)
	}
}

// ccuLike answers like a CCU: no meta API, checkrega answering rega. It
// fails the test when the lite token reaches it, on any path.
func ccuLike(t *testing.T, rega string, versionStatus int) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Errorf("token sent to %s", r.URL.Path)
		}
		if r.URL.Path == "/ise/checkrega.cgi" {
			_, _ = io.WriteString(w, rega)
			return
		}
		if versionStatus == http.StatusOK {
			// A web server that answers every path with its HTML shell.
			_, _ = io.WriteString(w, "<html><body>shell</body></html>")
			return
		}
		w.WriteHeader(versionStatus)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestDetectCCUAndUnknown(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		rega          string
		versionStatus int
		want          occulited.DetectionKind
	}{
		{"CCU", "OK\n", http.StatusNotFound, occulited.DetectCCU},
		{"CCU behind a guard", "OK", http.StatusUnauthorized, occulited.DetectCCU},
		{"starting CCU", "starting", http.StatusNotFound, occulited.DetectUnknown},
		// A lite box's HTML shell answers checkrega with HTML, never OK.
		{"html shell", "<html>", http.StatusOK, occulited.DetectUnknown},
	} {
		d, err := newClient(t, ccuLike(t, tc.rega, tc.versionStatus).URL, "olt_x").Detect(context.Background())
		if err != nil || d.Kind != tc.want {
			t.Errorf("%s: %+v %v", tc.name, d, err)
		}
	}
}

// TestDetectUnknownWhenTheProbeIsRefused: a checkrega answer the transport
// classifies as a refusal leaves the peer unknown, not unreachable.
func TestDetectUnknownWhenTheProbeIsRefused(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{
		"GET /ise/checkrega.cgi": answer(http.StatusUnauthorized, `{"error":"unauthenticated"}`),
	})
	d, err := newClient(t, b.URL(), "").Detect(context.Background())
	if err != nil || d.Kind != occulited.DetectUnknown {
		t.Errorf("detection %+v %v", d, err)
	}
}

func TestDetectRefusesAHigherMajor(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{"GET /api/meta/v1/version": answer(http.StatusOK,
		`{"api":"meta","version":1,"capabilities":{"pairing":true,"apis":{"meta":1,"rpc":2}}}`)})
	d, err := newClient(t, b.URL(), "").Detect(context.Background())
	var me *occulited.MajorError
	if !errors.Is(err, occulited.ErrUnsupportedMajor) || !errors.As(err, &me) || me.API != "rpc" || me.Got != 2 || me.Supported != 1 {
		t.Errorf("err %v", err)
	}
	if d.Kind != occulited.DetectLite {
		t.Errorf("detection %+v", d)
	}
}

func TestVersionWithoutCapabilitiesIsAnOlderBox(t *testing.T) {
	t.Parallel()
	v := occulited.Version{API: "meta"}
	if v.Pairing() || v.Majors()["auth"] != 1 || v.CheckMajors() != nil {
		t.Errorf("older box: pairing %v majors %v", v.Pairing(), v.Majors())
	}
	v.Capabilities = &occulited.Capabilities{APIs: map[string]int{"future": 9, "meta": 1}}
	if err := v.CheckMajors(); err != nil {
		t.Errorf("an unused API refused: %v", err)
	}
}

func TestDetectUnreachable(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	_, err := newClient(t, url, "").Detect(context.Background())
	if !errors.Is(err, hmrpc.ErrNoConnection) {
		t.Errorf("unreachable URL: %v", err)
	}
	if cc, ok := hmrpc.ErrorContext(err); !ok || cc.Method != "/api/meta/v1/version" {
		t.Errorf("context %+v %v", cc, ok)
	}
}
