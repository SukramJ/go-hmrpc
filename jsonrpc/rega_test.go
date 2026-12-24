// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
)

func TestEscapeStringEscapesBackslashAndQuoteOnly(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"":                    "",
		"plain":               "plain",
		`say "hi"`:            `say \"hi\"`,
		`back\slash`:          `back\\slash`,
		`mix\"both"`:          `mix\\\"both\"`,
		`\`:                   `\\`,
		`"`:                   `\"`,
		"hello world 1234 !@": "hello world 1234 !@",
		"val\twith\ttabs":     "val\twith\ttabs",
	}
	for in, want := range cases {
		if got := EscapeString(in); got != want {
			t.Errorf("EscapeString(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestSubstituteFillsAllPlaceholders(t *testing.T) {
	t.Parallel()
	got, err := Substitute(`string n = "##name##"; integer v = ##value##;`,
		map[string]string{"name": `a"b`, "value": "42"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := `string n = "a\"b"; integer v = 42;`; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestSubstituteReportsEveryMissingKey(t *testing.T) {
	t.Parallel()
	_, err := Substitute("##alpha## ##beta## ##gamma## ##alpha##", map[string]string{"gamma": "1"}, nil)
	if !errors.Is(err, ErrScriptParam) {
		t.Fatalf("err = %v, want ErrScriptParam", err)
	}
	for _, key := range []string{"alpha", "beta"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error should mention missing key %q: %v", key, err)
		}
	}
	if strings.Contains(err.Error(), "gamma") {
		t.Errorf("error names a key that was supplied: %v", err)
	}
}

func TestSubstituteNilParams(t *testing.T) {
	t.Parallel()
	got, err := Substitute("integer i = 42;", nil, nil)
	if err != nil || got != "integer i = 42;" {
		t.Fatalf("Substitute without placeholders = %q, %v", got, err)
	}
	if _, err := Substitute("##foo##", nil, nil); !errors.Is(err, ErrScriptParam) || !strings.Contains(err.Error(), "foo") {
		t.Fatalf("Substitute with an unfilled placeholder: %v", err)
	}
}

func TestSubstituteIgnoresUnreferencedParams(t *testing.T) {
	t.Parallel()
	got, err := Substitute(`##a##`, map[string]string{"a": "x", "b": "y"}, map[string][]string{"c": {"z"}})
	if err != nil || got != "x" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestSubstituteLeavesNonMatchingHashesAlone(t *testing.T) {
	t.Parallel()
	got, err := Substitute(`## not a match ##text##`, map[string]string{"text": "ok"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := `## not a match ok`; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestSubstituteAcceptsControlFreeValue(t *testing.T) {
	t.Parallel()
	got, err := Substitute(`string s = "##value##";`, map[string]string{"value": `he said "hi" \ ok`}, nil)
	if err != nil {
		t.Fatalf("a control-free value was rejected: %v", err)
	}
	if want := `string s = "he said \"hi\" \\ ok";`; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// A placeholder inside a `!#` line comment or a string literal ends at a line
// break, so a value carrying one would run as script on the CCU. Every control
// character is refused before anything is interpolated.
func TestSubstituteRefusesControlCharacters(t *testing.T) {
	t.Parallel()
	body := "!# Params: ##name## (string), ##value## (string)\nstring s = \"##value##\";"
	const inject = "dom.GetObject(1234).State(4711);"
	cases := []struct{ name, value string }{
		{"line feed", "AAA\n" + inject + "\n!#"},
		{"carriage return", "AAA\r" + inject},
		{"CRLF", "AAA\r\n" + inject},
		{"line feed after escaped quote", "\"\n" + inject},
		{"line feed after escaped backslash", "\\\n" + inject},
		{"NUL", "AAA\x00" + inject},
		{"vertical tab", "AAA\x0b" + inject},
		{"form feed", "AAA\x0c" + inject},
		{"horizontal tab", "AAA\t" + inject},
		{"DEL", "AAA\x7f" + inject},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			out, err := Substitute(body, map[string]string{"name": "n", "value": tc.value}, nil)
			if !errors.Is(err, ErrScriptParam) {
				t.Fatalf("err = %v, want ErrScriptParam; script:\n%s", err, out)
			}
			if !strings.Contains(err.Error(), "value (U+") {
				t.Errorf("error should name the offending parameter and code point: %v", err)
			}
			if out != "" {
				t.Errorf("a script came back with the error: %q", out)
			}
		})
	}
}

func TestSubstituteJoinsListsWithLineFeeds(t *testing.T) {
	t.Parallel()
	got, err := Substitute(`"##rooms##"`, nil, map[string][]string{"rooms": {"Kitchen", `Living "Room"`}})
	if err != nil {
		t.Fatal(err)
	}
	if want := "\"Kitchen\nLiving \\\"Room\\\"\""; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestSubstituteRefusesControlCharacterInListElement(t *testing.T) {
	t.Parallel()
	_, err := Substitute(`##rooms##`, nil, map[string][]string{"rooms": {"Kitchen", "evil\ndom.GetObject(1).State(1)"}})
	if !errors.Is(err, ErrScriptParam) || !strings.Contains(err.Error(), "rooms") {
		t.Fatalf("err = %v, want ErrScriptParam naming rooms", err)
	}
}

func TestSubstituteNamesEveryUnsafeParameter(t *testing.T) {
	t.Parallel()
	_, err := Substitute(`##a## ##b##`, map[string]string{"a": "x\ny", "b": "p\tq"}, nil)
	if !errors.Is(err, ErrScriptParam) {
		t.Fatal(err)
	}
	for _, want := range []string{"a (U+000A)", "b (U+0009)"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
}

func TestSanitizeJSONEscapesControlCharactersInsideStrings(t *testing.T) {
	t.Parallel()
	got := SanitizeJSON("{\"name\":\"line1\nline2\"}")
	if want := "{\"name\":\"line1\\u000aline2\"}"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	var out map[string]string
	if err := json.Unmarshal([]byte(got), &out); err != nil {
		t.Fatalf("sanitised output is not valid JSON: %v", err)
	}
	if out["name"] != "line1\nline2" {
		t.Errorf("round-tripped name = %q", out["name"])
	}
}

func TestSanitizeJSONEscapesEveryC0Character(t *testing.T) {
	t.Parallel()
	var inner strings.Builder
	for i := range 0x20 {
		inner.WriteByte(byte(i))
	}
	got := SanitizeJSON(`{"k":"` + inner.String() + `"}`)
	for i := range 0x20 {
		if strings.ContainsRune(got, rune(i)) {
			t.Errorf("raw control char 0x%02x survived in %q", i, got)
		}
	}
	var out map[string]string
	if err := json.Unmarshal([]byte(got), &out); err != nil {
		t.Fatalf("not valid JSON: %v", err)
	}
	if out["k"] != inner.String() {
		t.Errorf("value changed by the round trip")
	}
}

func TestSanitizeJSONLeavesStructureAndEscapesAlone(t *testing.T) {
	t.Parallel()
	for _, in := range []string{
		"",
		"[\n  {\"x\":1},\n  {\"x\":2}\n]",
		"[\t{\"x\":1},\t{\"x\":2}\t]",
		`{"a":"\n\t\"ok\""}`,
		`{"a":"\\"}`,
	} {
		if got := SanitizeJSON(in); got != in {
			t.Errorf("SanitizeJSON(%q) = %q, want unchanged", in, got)
		}
	}
}

// scriptCapture records the last script a fake CCU received.
type scriptCapture struct {
	seen  atomic.Value
	calls atomic.Int32
}

func (c *scriptCapture) lastScript() string {
	v, _ := c.seen.Load().(string)
	return v
}

// newScriptCCU answers ReGa.runScript with result and records the script.
func newScriptCCU(t *testing.T, capture *scriptCapture, result any) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var env envelope
		if err := json.Unmarshal(body, &env); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if env.Method != "ReGa.runScript" {
			http.Error(w, "wrong method: "+env.Method, http.StatusBadRequest)
			return
		}
		capture.calls.Add(1)
		script, _ := env.Params["script"].(string)
		capture.seen.Store(script)
		raw, _ := json.Marshal(map[string]any{"result": result})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func newRegaClient(t *testing.T, srvURL string, opts ...Option) *Client {
	t.Helper()
	c, err := NewClient(srvURL, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestRunScriptSendsTheScriptAndReturnsItsOutput(t *testing.T) {
	t.Parallel()
	capture := &scriptCapture{}
	srv := newScriptCCU(t, capture, "Hello 4711")
	c := newRegaClient(t, srv.URL)
	const script = `Write("Hello 4711");`
	out, err := c.RunScript(context.Background(), script)
	if err != nil {
		t.Fatalf("RunScript: %v", err)
	}
	if out != "Hello 4711" {
		t.Errorf("output = %q", out)
	}
	if capture.lastScript() != script {
		t.Errorf("server saw %q, want %q", capture.lastScript(), script)
	}
}

func TestRunScriptReturnsEmptyOutputForNullResult(t *testing.T) {
	t.Parallel()
	capture := &scriptCapture{}
	srv := newScriptCCU(t, capture, nil)
	c := newRegaClient(t, srv.URL)
	out, err := c.RunScript(context.Background(), "x")
	if err != nil || out != "" {
		t.Fatalf("RunScript = %q, %v; want empty output", out, err)
	}
}

func TestRunScriptSendsAScriptOnceAfterALostReplyUnlessRepeatable(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		opts []CallOption
		want int
	}{
		{"unmarked", nil, 1},
		{"repeatable", []CallOption{RepeatAfterLostReply()}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := newDroppingServer(t, "ReGa.runScript")
			c := newRegaClient(t, srv.URL)
			_, err := c.RunScript(ctxTimeout(t), "Write(1);", tc.opts...)
			if tc.want == 1 && !errors.Is(err, hmrpc.ErrReplyLost) {
				t.Errorf("err = %v, want ErrReplyLost", err)
			}
			if tc.want == 2 && err != nil {
				t.Errorf("err = %v, want the resend to succeed", err)
			}
			if n := srv.count("ReGa.runScript"); n != tc.want {
				t.Fatalf("ReGa.runScript reached the CCU %d times, want %d", n, tc.want)
			}
		})
	}
}

func TestRunScriptJSONParsesSanitisedOutput(t *testing.T) {
	t.Parallel()
	capture := &scriptCapture{}
	srv := newScriptCCU(t, capture, "{\"id\":\"X\",\"description\":\"line1\nline2\"}")
	c := newRegaClient(t, srv.URL)
	var out struct {
		ID          string `json:"id"`
		Description string `json:"description"`
	}
	if err := c.RunScriptJSON(context.Background(), "s", &out); err != nil {
		t.Fatalf("RunScriptJSON: %v", err)
	}
	if out.ID != "X" || out.Description != "line1\nline2" {
		t.Errorf("got %+v", out)
	}
}

func TestRunScriptJSONAcceptsMultiLineDocument(t *testing.T) {
	t.Parallel()
	capture := &scriptCapture{}
	srv := newScriptCCU(t, capture, "[\n  {\"id\":\"1\"},\n  {\"id\":\"2\"}\n]")
	c := newRegaClient(t, srv.URL)
	var out []map[string]string
	if err := c.RunScriptJSON(context.Background(), "s", &out); err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 {
		t.Fatalf("got %d items, want 2", len(out))
	}
}

func TestRunScriptJSONFailsAsClientExceptionOnNonJSON(t *testing.T) {
	t.Parallel()
	for _, reply := range []string{"not json", ""} {
		capture := &scriptCapture{}
		srv := newScriptCCU(t, capture, reply)
		c := newRegaClient(t, srv.URL)
		var out any
		err := c.RunScriptJSON(context.Background(), "s", &out)
		if !errors.Is(err, hmrpc.ErrClientException) {
			t.Errorf("reply %q: err = %v, want ErrClientException", reply, err)
		}
	}
}

func TestRunScriptJSONPropagatesCallErrors(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, map[string]func(envelope) any{
		"ReGa.runScript": func(envelope) any { return http.StatusInternalServerError },
	})
	defer srv.Close()
	c := newRegaClient(t, srv.URL)
	var out any
	if err := c.RunScriptJSON(context.Background(), "s", &out); !errors.Is(err, hmrpc.ErrInternalBackendException) {
		t.Fatalf("err = %v, want ErrInternalBackendException", err)
	}
}

func TestRunScriptReturnsOnContextTimeout(t *testing.T) {
	t.Parallel()
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) { <-block }))
	t.Cleanup(func() { close(block); srv.Close() })
	c := newRegaClient(t, srv.URL)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.RunScript(ctx, "s"); err == nil {
		t.Fatal("expected an error when the context expires")
	}
}

func TestRunScriptConcurrentCallsReachTheServer(t *testing.T) {
	t.Parallel()
	capture := &scriptCapture{}
	srv := newScriptCCU(t, capture, "ok")
	c := newRegaClient(t, srv.URL)
	const goroutines = 10
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			_, _ = c.RunScript(context.Background(), "Write(1);")
		}()
	}
	wg.Wait()
	if n := capture.calls.Load(); n != goroutines {
		t.Errorf("%d calls reached the server, want %d", n, goroutines)
	}
}
