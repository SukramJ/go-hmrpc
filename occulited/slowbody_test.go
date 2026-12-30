// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited

import (
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"
)

// roundTripFunc is a scripted transport.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestRefusalWithAnEndlessBodyEnds: an answer that refuses the request and then
// neither sends nor ends its body fails the call instead of holding it, and the
// stream readers report the end and try again.
func TestRefusalWithAnEndlessBodyEnds(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusTooManyRequests} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				c, err := New(Config{BaseURL: "http://box"})
				if err != nil {
					t.Fatal(err)
				}
				c.stream.Transport = NewTransport(roundTripFunc(func(r *http.Request) (*http.Response, error) {
					body, _ := io.Pipe()
					// As a real transport does: the end of the request ends the body.
					context.AfterFunc(r.Context(), func() { _ = body.Close() })
					return &http.Response{StatusCode: status, Header: http.Header{}, Body: body, Request: r}, nil
				}), StaticToken(""))
				rpc := c.Events(t.Context(), EventsOptions{})
				meta := c.MetaEvents(t.Context(), MetaStreamOptions{})
				var errs [2]error
				for i := range errs {
					select {
					case m := <-rpc.Messages():
						errs[0] = m.Err
					case m := <-meta.Messages():
						errs[1] = m.Err
					case <-time.After(DefaultHeartbeatTimeout):
						t.Fatalf("a stream reader still waits for the body (%d of 2 ended)", i)
					}
				}
				_, backupErr := c.DownloadBackup(t.Context())
				for _, err := range append(errs[:], backupErr) {
					if apiErr, ok := errors.AsType[*APIError](err); !ok || apiErr.Status != status {
						t.Errorf("error %v, want an APIError with status %d", err, status)
					}
				}
			})
		})
	}
}

// TestReadErrorBodyStopsWaiting holds the deadline against real connections,
// plain and compressed: what arrived in time is kept.
func TestReadErrorBodyStopsWaiting(t *testing.T) {
	t.Parallel()
	const sent = "some text"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/gzip" {
			w.Header().Set("Content-Encoding", "gzip")
			zw := gzip.NewWriter(w)
			_, _ = io.WriteString(zw, sent)
			_ = zw.Flush()
		} else {
			_, _ = io.WriteString(w, sent)
		}
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	for _, path := range []string{"/plain", "/gzip"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+path, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = resp.Body.Close() })
		done := make(chan struct{})
		var raw []byte
		var readErr error
		go func() {
			defer close(done)
			raw, readErr = readErrorBody(resp.Body, 200*time.Millisecond)
		}()
		select {
		case <-done:
			if readErr == nil || string(raw) != sent {
				t.Errorf("%s: read %q, %v", path, raw, readErr)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s: still reading", path)
		}
	}
}
