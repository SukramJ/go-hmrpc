// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakeJSONAPI answers the calls of the json part: a session for any login, one
// room whose name is written as the CCU writes a slash, and an empty list for
// everything else.
func fakeJSONAPI(t *testing.T, room string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var call struct {
			Method string `json:"method"`
		}
		_ = json.NewDecoder(req.Body).Decode(&call)
		result := `[]`
		switch call.Method {
		case "Session.login":
			result = `"SeSsIoN123"`
		case "Room.getAll":
			result = `[{"id":"1234","name":"` + strings.ReplaceAll(room, "/", `\/`) + `","channelIds":[]}]`
		}
		_, _ = io.WriteString(w, `{"version":"1.1","result":`+result+`,"error":null}`)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestCapturedLoginHoldsThePlaceholders runs the json part against a fake CCU
// with credentials JSON writes with escapes, and reads the login fixture back.
func TestCapturedLoginHoldsThePlaceholders(t *testing.T) {
	for _, pass := range []string{"Plain42x", "a&b42", "a<b>42", `a"b42`, `a\b42`, "a/b42", "aüb42"} {
		t.Run(pass, func(t *testing.T) {
			const room = "Bad/WC Süd"
			r := newRun()
			r.user, r.pass, r.ctx = pass+"-user", pass, context.Background()
			r.anon.AddFixed(r.pass, "password")
			r.anon.AddFixed(r.user, "user")
			r.json(fakeJSONAPI(t, room).URL)
			r.flush()
			dir := t.TempDir()
			if err := r.write(dir); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(filepath.Join(dir, "jsonrpc", "api", "Session.login.request"))
			if err != nil {
				t.Fatal(err)
			}
			var login struct {
				Params map[string]any `json:"params"`
			}
			if err := json.Unmarshal(raw, &login); err != nil {
				t.Fatalf("%s: %v", raw, err)
			}
			if login.Params["username"] != "user" || login.Params["password"] != "password" {
				t.Errorf("login fixture %s", raw)
			}

			raw, err = os.ReadFile(filepath.Join(dir, "jsonrpc", "api", "Room.getAll.response"))
			if err != nil {
				t.Fatal(err)
			}
			var rooms struct {
				Result []struct {
					Name string `json:"name"`
				} `json:"result"`
			}
			if err := json.Unmarshal(raw, &rooms); err != nil || len(rooms.Result) != 1 {
				t.Fatalf("%s: %v", raw, err)
			}
			if got := rooms.Result[0].Name; got == room || len(got) != len(room) {
				t.Errorf("room name %q became %q", room, got)
			}
		})
	}
}

// TestWriteChecksTheDecodedStrings: a string inside a string is escaped twice,
// a form the replacement does not look for. The decoded fixture shows it.
func TestWriteChecksTheDecodedStrings(t *testing.T) {
	for name, body := range map[string]string{
		"JSON in JSON": `{"result":"{\"name\":\"Bad\\\/WC\"}"}`,
		"XML in JSON":  `{"result":"<v>Bad\u0026#47;WC</v>"}`,
		"JSON in XML":  `<v a="1">{"name":"Bad&#92;/WC"}</v>`,
		"attribute":    `<v a="Bad&amp;#x2F;WC"/>`,
		"after text":   `ok<xml><v>Bad&amp;#x2F;WC</v></xml>`,
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			r := newRun()
			r.anon.Add("Bad/WC")
			r.out = []*Exchange{{Name: "n", Protocol: "jsonrpc", Target: "t", resp: []byte(body)}}
			if err := r.write(dir); err == nil || !strings.Contains(err.Error(), "nothing written") {
				t.Fatalf("err = %v", err)
			}
			if entries, _ := os.ReadDir(dir); len(entries) != 0 {
				t.Fatalf("wrote %d entries", len(entries))
			}
		})
	}
}

// TestWriteRefusesABodyTheReplacementBroke: an original that matches the letter
// of an escape leaves a body no reader takes, and nothing could check it.
func TestWriteRefusesABodyTheReplacementBroke(t *testing.T) {
	r := newRun()
	r.anon.AddFixed("nabc", "xxxx")
	r.out = []*Exchange{{Name: "n", Protocol: "jsonrpc", Target: "t", resp: []byte(`{"result":"1\nabc"}`)}}
	if err := r.write(t.TempDir()); err == nil || !strings.Contains(err.Error(), "nothing written") {
		t.Fatalf("err = %v", err)
	}
}
