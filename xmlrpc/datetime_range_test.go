// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"encoding/xml"
	"errors"
	"strings"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/value"
)

func decodeDateTime(t *testing.T, text string) (value.Value, error) {
	t.Helper()
	d := xml.NewDecoder(strings.NewReader("<value><dateTime.iso8601>" + text + "</dateTime.iso8601></value>"))
	tok, err := d.Token()
	if err != nil {
		t.Fatal(err)
	}
	start, ok := tok.(xml.StartElement)
	if !ok {
		t.Fatalf("first token %T", tok)
	}
	return DecodeValue(d, start)
}

// TestDateTimeWithoutAJSONFormIsRefused: a date-time that decodes can be
// written as JSON, as read and in UTC.
func TestDateTimeWithoutAJSONFormIsRefused(t *testing.T) {
	t.Parallel()
	for _, s := range []string{
		"2026-01-02T03:04:05+24:00",
		"9999-12-31T23:59:59-23:59",
		"0000-01-01T00:00:00+23:59",
	} {
		if v, err := decodeDateTime(t, s); err == nil {
			t.Errorf("%s decoded as %v", s, v)
		}
	}
	for _, s := range []string{
		"20260102T03:04:05", "2026-01-02T03:04:05Z", "2026-01-02T03:04:05+02:00",
		"00000101T00:00:00", "99991231T23:59:59",
	} {
		v, err := decodeDateTime(t, s)
		if err != nil {
			t.Errorf("%s: %v", s, err)
			continue
		}
		dt, ok := v.(value.DateTime)
		if !ok {
			t.Fatalf("%s decoded as %T", s, v)
		}
		_, errRead := time.Time(dt).MarshalJSON()
		_, errUTC := time.Time(dt).UTC().MarshalJSON()
		if err := errors.Join(errRead, errUTC); err != nil {
			t.Errorf("%s: %v", s, err)
		}
	}
	// The offset is kept as sent.
	v, err := decodeDateTime(t, "2026-01-02T03:04:05+02:00")
	if err != nil {
		t.Fatal(err)
	}
	if got := time.Time(v.(value.DateTime)).Format(time.RFC3339); got != "2026-01-02T03:04:05+02:00" { //nolint:forcetypeassert // checked above
		t.Errorf("decoded as %s", got)
	}
}
