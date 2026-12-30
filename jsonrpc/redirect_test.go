// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
)

// redirecting returns a server that redirects everything with status to a
// second one, and the count of requests the second one got.
func redirecting(t *testing.T, status int) (first *httptest.Server, reached *atomic.Int32) {
	t.Helper()
	reached = new(atomic.Int32)
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached.Add(1)
		_, _ = io.WriteString(w, `{"result":"SeSsIoN123"}`)
	}))
	t.Cleanup(second.Close)
	first = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, second.URL+r.URL.Path, status)
	}))
	t.Cleanup(first.Close)
	return first, reached
}

// The login carries the password, so it goes to the configured endpoint only.
func TestCallAndBackupFollowNoRedirect(t *testing.T) {
	t.Parallel()
	for _, status := range []int{301, 302, 303, 307, 308} {
		srv, reached := redirecting(t, status)
		c, _ := NewClient(srv.URL+"/api/homematic.cgi", WithCredentials("u", "p"), WithHTTPClient(&http.Client{}))
		if err := c.Login(context.Background()); !errors.Is(err, hmrpc.ErrClientException) {
			t.Errorf("%d: login: %v, want ErrClientException", status, err)
		}
		c.setSession("sess")
		if _, err := c.DownloadBackup(context.Background()); err == nil {
			t.Errorf("%d: the redirect target's answer was taken as the backup", status)
		}
		if n := reached.Load(); n != 0 {
			t.Errorf("%d: %d requests followed the redirect", status, n)
		}
	}
}

func TestBackupAsksTheConsumersRedirectPolicy(t *testing.T) {
	t.Parallel()
	srv, reached := redirecting(t, http.StatusFound)
	asked := 0
	c, _ := NewClient(srv.URL+"/api/homematic.cgi", WithHTTPClient(&http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { asked++; return errors.New("not there") },
	}))
	c.setSession("sess")
	if _, err := c.DownloadBackup(context.Background()); err == nil || asked != 1 || reached.Load() != 0 {
		t.Errorf("err %v, policy asked %d times, %d requests followed", err, asked, reached.Load())
	}
}

func (c *Client) setSession(id string) {
	c.mu.Lock()
	c.sessionID, c.lastSessionRefresh = id, time.Now()
	c.mu.Unlock()
}

func TestBackupErrorsDoNotCarryTheSession(t *testing.T) {
	t.Parallel()
	c, _ := NewClient("http://127.0.0.1:1/api/homematic.cgi")
	c.setSession("SeSsIoN123")
	_, err := c.DownloadBackup(context.Background())
	if !errors.Is(err, hmrpc.ErrNoConnection) || strings.Contains(err.Error(), "SeSsIoN123") {
		t.Errorf("err = %v", err)
	}
}

// TestBackupDoesNotWaitForTheEndOfAnErrorBody: the body of an error answer
// never ends here, and nothing reads it.
func TestBackupDoesNotWaitForTheEndOfAnErrorBody(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "x")
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
	}))
	defer srv.Close()
	c, _ := NewClient(srv.URL + "/api/homematic.cgi")
	c.setSession("sess")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.DownloadBackup(ctx); !errors.Is(err, hmrpc.ErrInternalBackendException) || ctx.Err() != nil {
		t.Errorf("err = %v, ctx %v", err, ctx.Err())
	}
}

// limitedWriter takes n bytes and then refuses, as a caller that bounds the
// size of a backup does.
type limitedWriter struct {
	n   int
	got []byte
}

var errFull = errors.New("full")

func (w *limitedWriter) Write(b []byte) (int, error) {
	if len(w.got)+len(b) > w.n {
		return 0, errFull
	}
	w.got = append(w.got, b...)
	return len(b), nil
}

// TestBackupToAWriter: the archive arrives whole, a writer that refuses ends the
// download, and an answer that is no archive writes nothing.
func TestBackupToAWriter(t *testing.T) {
	t.Parallel()
	archive := bytes.Repeat([]byte("sbk\x00"), 100_000)
	page := []byte("\n<!DOCTYPE html><html></html>")
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(body) }))
	defer srv.Close()
	c, _ := NewClient(srv.URL + "/api/homematic.cgi")
	c.setSession("sess")

	body = archive
	w := &limitedWriter{n: len(archive)}
	if n, err := c.DownloadBackupTo(t.Context(), w); err != nil || n != int64(len(archive)) || !bytes.Equal(w.got, archive) {
		t.Errorf("whole archive: %d bytes written, %d reported, %v", len(w.got), n, err)
	}
	w = &limitedWriter{n: len(archive) / 2}
	if n, err := c.DownloadBackupTo(t.Context(), w); !errors.Is(err, errFull) || n != int64(len(w.got)) {
		t.Errorf("refusing writer: %d bytes written, %d reported, %v", len(w.got), n, err)
	}
	body = page
	w = &limitedWriter{n: len(page)}
	if n, err := c.DownloadBackupTo(t.Context(), w); !errors.Is(err, hmrpc.ErrMalformed) || n != 0 || len(w.got) != 0 {
		t.Errorf("HTML page: %d bytes written, %d reported, %v", len(w.got), n, err)
	}
}

func TestBackupRefusesAnAnswerThatIsNoArchive(t *testing.T) {
	t.Parallel()
	for body, want := range map[string]error{
		"":                                 hmrpc.ErrMalformed,
		"\n<!DOCTYPE html><html></html>":   hmrpc.ErrMalformed,
		"ERROR: creating backup returned ": hmrpc.ErrInternalBackendException,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, body) }))
		c, _ := NewClient(srv.URL + "/api/homematic.cgi")
		c.setSession("sess")
		if data, err := c.DownloadBackup(context.Background()); !errors.Is(err, want) || data != nil {
			t.Errorf("%q: %q, %v, want %v", body, data, err, want)
		}
		srv.Close()
	}
}

func TestNewClientErrorHoldsNoPassword(t *testing.T) {
	t.Parallel()
	if _, err := NewClient("htp://user:pa55@ccu/"); err == nil || strings.Contains(err.Error(), "pa55") {
		t.Errorf("err = %v", err)
	}
}
