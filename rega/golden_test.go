// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package rega

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"sukramj.dev/go-hmrpc/hmrpctest"
)

// goldenRun replays one captured /tclrega.exe exchange: the server answers
// with the CCU's bytes, and the client is given the marker the capture
// used, so its request must equal the captured one byte for byte.
func goldenRun(t *testing.T, name string) (*Result, error) {
	t.Helper()
	golden := hmrpctest.Golden()
	wantReq, err := fs.ReadFile(golden, "rega/ReGaHss/"+name+".request")
	if err != nil {
		t.Fatal(err)
	}
	resp, err := fs.ReadFile(golden, "rega/ReGaHss/"+name+".response")
	if err != nil {
		t.Fatal(err)
	}
	i := bytes.LastIndex(wantReq, []byte("\n;\nboolean "))
	if i < 0 {
		t.Fatalf("%s: captured request has no completion marker", name)
	}
	script := string(wantReq[:i])
	marker := strings.TrimSuffix(string(wantReq[i+len("\n;\nboolean "):]), " = true;")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ := io.ReadAll(r.Body)
		if r.URL.Path != Path || !bytes.Equal(got, wantReq) {
			t.Errorf("%s: request %s %q, captured %q", name, r.URL.Path, got, wantReq)
		}
		w.Header().Set("Content-Type", "text/xml; charset=iso-8859-1")
		_, _ = w.Write(resp)
	}))
	t.Cleanup(srv.Close)
	c, err := NewClient(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	c.marker = func() (string, error) { return marker, nil }
	// The captured scripts are ISO-8859-1 bytes; the client takes UTF-8.
	return c.Run(context.Background(), latin1String(script))
}

func latin1String(s string) string {
	r := make([]rune, len(s))
	for i := range len(s) {
		r[i] = rune(s[i])
	}
	return string(r)
}

func TestGoldenRunsDecodeAsTheCCUAnswered(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		err    error
		output string
		vars   []Var
	}{
		{"run_arith", nil, "3\r\n", []Var{{"a", "3"}, {"s", "x"}}},
		{"run_types", nil, "", []Var{{"i", "5"}, {"t", "abc"}, {"b", "true"}, {"r", "1.500000"}}},
		{"run_latin1", nil, "äöüß\r\n", []Var{{"u", "äöüß"}}},
		// The script wrote a trailer look-alike; the endpoint's own trailer
		// is the last one, and a value is unescaped.
		{"run_escape", nil, "<xml><exec>x</exec></xml>\r\n", []Var{{"t", "<a&b>"}}},
		{"run_no_semicolon", nil, "1\r\n", nil},
		{"run_comment_last", nil, "1\r\n", nil},
		{"run_empty", nil, "", nil},
		// Not parsed: no output, no variables, no marker.
		{"run_syntax_error", ErrSyntax, "", nil},
		// Stopped at o.Name() on a missing object: "b" is never written,
		// and the boolean declared after the error keeps its default.
		{"run_runtime_error", ErrAborted, "a\r\nnull\r\n", []Var{{"o", "null"}, {"reached", "false"}}},
	}
	for _, c := range cases {
		res, err := goldenRun(t, c.name)
		if !errors.Is(err, c.err) || (c.err == nil) != (err == nil) {
			t.Errorf("%s: err = %v, want %v", c.name, err, c.err)
		}
		if res == nil {
			t.Errorf("%s: no result", c.name)
			continue
		}
		if res.Output != c.output || !slices.Equal(res.Vars, c.vars) {
			t.Errorf("%s: output %q vars %q, want %q %q", c.name, res.Output, res.Vars, c.output, c.vars)
		}
	}
}
