// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// checkRegaPath is the CCU's ReGa readiness marker. The CGI runs the ReGa
// script Write("OK") and answers its output, or the Tcl error text when
// ReGaHss does not answer (OpenCCU-Base www/ise/checkrega.cgi:3-16); while
// the web server itself is still starting the request fails. The marker gates registration so
// that what a consumer loads from ReGaHss in [Hooks.BeforeRegister] (device
// names, above all) is there before the first device is announced.
const checkRegaPath = "/ise/checkrega.cgi"

// checkRegaReadyBody is the body of a ready CCU.
const checkRegaReadyBody = "OK"

// probeReady performs one GET of checkrega.cgi and reports whether the CCU
// is ready, with the reason when it is not.
func (c *Connection) probeReady(ctx context.Context) (ready bool, reason string) {
	ctx, cancel := context.WithTimeout(ctx, c.pol.Readiness.ProbeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.webURL+checkRegaPath, http.NoBody)
	if err != nil {
		return false, "request: " + err.Error()
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return false, "unreachable: " + err.Error()
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		// Drained so the connection can be reused.
		_, _ = io.CopyN(io.Discard, resp.Body, 1<<10)
		return false, "checkrega.cgi answered HTTP " + strconv.Itoa(resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64))
	if err != nil {
		return false, "read: " + err.Error()
	}
	if strings.TrimSpace(string(body)) != checkRegaReadyBody {
		return false, "ReGa not serving yet"
	}
	return true, ""
}

// waitReady probes until the CCU is ready, ctx ends or timeout elapses
// (zero: no bound). onFirstMiss is called once with the reason of the first
// failed probe. It returns whether readiness was observed and, if not, the
// last reason.
func (c *Connection) waitReady(ctx context.Context, timeout time.Duration, onFirstMiss func(reason string)) (ready bool, reason string) {
	var deadline <-chan time.Time
	if timeout > 0 {
		t := time.NewTimer(timeout)
		defer t.Stop()
		deadline = t.C
	}
	for attempt := 0; ; attempt++ {
		ok, why := c.probeReady(ctx)
		if ok {
			return true, ""
		}
		reason = why
		if ctx.Err() != nil {
			return false, ctx.Err().Error()
		}
		if attempt == 0 && onFirstMiss != nil {
			onFirstMiss(reason)
		}
		t := time.NewTimer(c.pol.Readiness.Interval)
		select {
		case <-ctx.Done():
			t.Stop()
			return false, ctx.Err().Error()
		case <-deadline:
			t.Stop()
			return false, "readiness timeout: " + reason
		case <-t.C:
		}
	}
}
