// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// written runs body through the collectors and write, and returns the fixture.
func written(t *testing.T, body string) string {
	t.Helper()
	r := newRun()
	r.collectBody([]byte(body))
	r.out = []*Exchange{{Name: "n", Protocol: "occulited", Target: "lite", resp: []byte(body)}}
	r.flush()
	dir := t.TempDir()
	if err := r.write(dir); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "occulited", "lite", "n.response"))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestNetworkAddressesAreReplacedWhereverTheyStand(t *testing.T) {
	out := written(t, `{"url":"http://192.0.2.17:8080/x","text":"seen at 192.0.2.18. Then gone",`+
		`"v6":"tcp://[2001:db8::17]:80","mac":"via 00:00:5E:00:53:17","dash":"00-00-5e-00-53-18",`+
		`"slash":"http:\/\/192.0.2.19\/","local":"http://127.0.0.1:80/","time":"07:00:00","any":"on 0.0.0.0:80","version":"3.89.15"}`)
	for _, gone := range []string{"192.0.2.", "2001:db8", "00:00:5E", "00-00-5e"} {
		if strings.Contains(out, gone) {
			t.Errorf("%s survived: %s", gone, out)
		}
	}
	for _, kept := range []string{":8080/x", "http://127.0.0.1:80/", "07:00:00", "on 0.0.0.0:80", "3.89.15"} {
		if !strings.Contains(out, kept) {
			t.Errorf("%s was replaced: %s", kept, out)
		}
	}
}

func TestUPnPDescriptionLosesItsSerialAndHostName(t *testing.T) {
	const doc = `<?xml version="1.0"?><root><device><friendlyName>openccu-lite - cellarbox</friendlyName>` +
		`<manufacturer>openccu-lite</manufacturer><modelName>openccu-lite</modelName>` +
		`<modelDescription>openccu-lite SERIAL</modelDescription><serialNumber>SERIAL</serialNumber>` +
		`<UDN>uuid:upnp-BasicDevice-1_0-SERIAL</UDN></device></root>`
	for _, serial := range []string{"0000000012345678", "c0ffee12345678"} {
		out := written(t, strings.ReplaceAll(doc, "SERIAL", serial))
		if strings.Contains(out, serial) || strings.Contains(out, "cellarbox") {
			t.Errorf("serial or host name survived: %s", out)
		}
		if strings.Count(out, "openccu-lite") != 4 || !strings.Contains(out, "uuid:upnp-BasicDevice-1_0-") {
			t.Errorf("a protocol word was replaced: %s", out)
		}
	}
	out := written(t, strings.Replace(doc, "upnp-BasicDevice-1_0-SERIAL", "01234567-89ab-cdef-0123-456789abcdef", 1))
	if strings.Contains(out, "456789abcdef") {
		t.Errorf("the UUID survived: %s", out)
	}
}

func TestEnumNodeIDsAreReplacedLikeTheirNames(t *testing.T) {
	out := written(t, `{"enums":{"room":{"tree":[{"id":"cellar","name":"Cellar","children":[{"id":"wine-rack","name":"Rack"}]}]}},`+
		`"objects":{"x":{"enums":["room/cellar/wine-rack"]}},"types":[{"id":"hmip.heating.group"}]}`)
	for _, gone := range []string{"cellar", "Cellar", "wine-rack", "Rack"} {
		if strings.Contains(out, gone) {
			t.Errorf("%s survived: %s", gone, out)
		}
	}
	if !strings.Contains(out, "hmip.heating.group") || !strings.Contains(out, `"room/`) {
		t.Errorf("a protocol word was replaced: %s", out)
	}
}

func TestMembersKeptAsTheyAreAreNamed(t *testing.T) {
	r := newRun()
	r.collectBody([]byte(`{"name":"Cellar","comment":"free text"}`))
	if !r.unlisted["comment"] || r.unlisted["name"] {
		t.Errorf("unlisted %v", r.unlisted)
	}
}
