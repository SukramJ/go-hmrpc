// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package repeatlog

import (
	"bytes"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestRepeatsAreLoggedOncePerHourWithTheirNumber(t *testing.T) {
	var out bytes.Buffer
	l := New(slog.New(slog.NewTextHandler(&out, nil)))
	now := time.Unix(1, 0)
	l.now = func() time.Time { return now }
	for range 5 {
		l.Log(slog.LevelWarn, "a", "kept")
	}
	l.Log(slog.LevelWarn, "b", "other")
	now = now.Add(Every)
	l.Log(slog.LevelWarn, "a", "kept")
	got := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(got) != 3 || strings.Contains(got[0], "not_logged") || !strings.Contains(got[2], "not_logged_since=4") {
		t.Errorf("records:\n%s", out.String())
	}
}

func TestKindsAreBounded(t *testing.T) {
	var out bytes.Buffer
	l := New(slog.New(slog.NewTextHandler(&out, nil)))
	now := time.Unix(1, 0)
	l.now = func() time.Time { return now }
	for i := range 10 * maxRepeats {
		l.Log(slog.LevelWarn, strconv.Itoa(i), "m")
	}
	if n := len(l.kinds); n > maxRepeats+1 {
		t.Errorf("%d kinds kept", n)
	}
	if n := strings.Count(out.String(), "\n"); n != maxRepeats+1 {
		t.Errorf("%d records, want %d", n, maxRepeats+1)
	}
	now = now.Add(Every)
	l.Log(slog.LevelWarn, "new", "m")
	if n := len(l.kinds); n != 1 {
		t.Errorf("%d kinds kept after they ran out", n)
	}
}
