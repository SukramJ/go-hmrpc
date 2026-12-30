// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"bytes"
	"encoding/xml"
	"errors"
	"log/slog"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
)

// longText is 256 KiB of a byte %q writes as six characters.
var longText = strings.Repeat("\x80", 256<<10)

func callWith(inner string) string {
	return `<?xml version="1.0" encoding="ISO-8859-1"?><methodCall><methodName>event</methodName><params><param><value>` +
		inner + `</value></param></params></methodCall>`
}

// malformedCalls are requests with a long text where the decoder reports an
// error about that text.
func malformedCalls() map[string]string {
	name := strings.Repeat("n", len(longText))
	return map[string]string{
		"int":             callWith("<int>" + longText + "</int>"),
		"i4 out of range": callWith("<i4>" + strings.Repeat("9", len(longText)) + "</i4>"),
		"boolean":         callWith("<boolean>" + longText + "</boolean>"),
		"double":          callWith("<double>" + longText + "</double>"),
		"dateTime":        callWith("<dateTime.iso8601>" + longText + "</dateTime.iso8601>"),
		"base64":          callWith("<base64>" + longText + "</base64>"),
		"unknown kind":    callWith("<" + name + ">1</" + name + ">"),
		"nested element":  callWith("<int><" + name + "/></int>"),
		"closing element": callWith("<int>1</" + name + ">"),
		"root element":    "<" + name + "/>",
		"charset":         `<?xml version="1.0" encoding="` + name + `"?><methodCall/>`,
		"xml version":     `<?xml version="` + name + `"?><methodCall/>`,
	}
}

func TestDecodeErrorsDoNotGrowWithTheText(t *testing.T) {
	t.Parallel()
	for name, doc := range malformedCalls() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := DecodeCall(strings.NewReader(doc))
			if !errors.Is(err, hmrpc.ErrMalformed) {
				t.Fatalf("not ErrMalformed (%d bytes of text)", len(err.Error()))
			}
			if n := len(err.Error()); n > 1024 {
				t.Errorf("error text of %d bytes", n)
			}
		})
	}
}

func TestDecodeErrorsKeepTheirCause(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		inner string
		want  error
	}{
		{"<int>x</int>", strconv.ErrSyntax},
		{"<int>2147483648</int>", strconv.ErrRange},
		{"<double>x</double>", strconv.ErrSyntax},
		{"<double>1e999</double>", strconv.ErrRange},
	} {
		_, err := DecodeCall(strings.NewReader(callWith(tc.inner)))
		if !errors.Is(err, tc.want) || !errors.Is(err, hmrpc.ErrMalformed) {
			t.Errorf("%s: %v, want %v", tc.inner, err, tc.want)
		}
	}
	_, err := DecodeCall(strings.NewReader("<methodCall></" + strings.Repeat("n", 4096) + ">"))
	if se, ok := errors.AsType[*xml.SyntaxError](err); !ok || se.Line != 1 {
		t.Errorf("syntax error %v (found: %v)", se, ok)
	}
}

// TestServerAnswersMalformedRequestsWithAFixedSentence posts each request:
// the answer is the same short text for all, the detail is in the debug log,
// shortened, and the memory used stays in proportion to the request.
func TestServerAnswersMalformedRequestsWithAFixedSentence(t *testing.T) { //nolint:paralleltest // measures the allocations of the process
	for name, doc := range malformedCalls() {
		t.Run(name, func(t *testing.T) {
			var logs bytes.Buffer
			p := newPair(t, WithLogger(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))))
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			status, body := p.post(t, doc)
			runtime.ReadMemStats(&after)
			if status != http.StatusBadRequest || body != "decode request failed\n" {
				t.Errorf("status %d, answer of %d bytes", status, len(body))
			}
			if n := logs.Len(); n == 0 || n > 4096 {
				t.Errorf("%d bytes logged", n)
			}
			allocated := after.TotalAlloc - before.TotalAlloc
			t.Logf("allocated %.1f times the request", float64(allocated)/float64(len(doc)))
			// Decoding alone takes 4 to 17 times the request, 24 with the
			// race detector; quoting the text took 120 to 256.
			if allocated > 40*uint64(len(doc)) {
				t.Errorf("allocated %d bytes for a request of %d", allocated, len(doc))
			}
		})
	}
}
