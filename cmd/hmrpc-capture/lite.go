// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"sukramj.dev/go-hmrpc/occulited"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// readToken reads an openccu-lite token file: the token alone, on one line.
func readToken(path string) (string, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // a developer-supplied path
	if err != nil {
		return "", err
	}
	t := strings.TrimSpace(string(raw))
	if t == "" || strings.ContainsAny(t, " \n=") {
		return "", errors.New("token file must hold the token alone")
	}
	return t, nil
}

// liteProxy forwards the client's requests to the box and records each
// exchange. It forwards only reads: GET outside the backup download and
// the event streams, an XML-RPC call whose method is on the read
// allowlist, and the paramset-description lookup. Anything else is
// refused here and never reaches the box.
type liteProxy struct {
	target *url.URL
	hc     *http.Client
	mu     sync.Mutex
	got    []*Exchange
}

// liteAllowed reports whether a request may reach the box.
func liteAllowed(method, path string, body []byte) bool {
	switch method {
	case http.MethodGet:
		return !strings.HasSuffix(path, "/backup") && !strings.Contains(path, "/events")
	case http.MethodPost:
		if strings.HasPrefix(path, "/api/rpc/v1/paramsets/") {
			return true
		}
		if strings.HasPrefix(path, "/api/rpc/v1/xmlrpc/") {
			mc, err := xmlrpc.DecodeCall(bytes.NewReader(body))
			return err == nil && readMethods[mc.Method]
		}
	}
	return false
}

func (p *liteProxy) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !liteAllowed(req.Method, req.URL.Path, body) {
		http.Error(w, "hmrpc-capture: not a read", http.StatusForbidden)
		panic("hmrpc-capture: refusing " + req.Method + " " + req.URL.Path)
	}
	out, err := http.NewRequestWithContext(req.Context(), req.Method, p.target.String()+req.URL.RequestURI(), bytes.NewReader(body)) //nolint:gosec // the target is the developer-named box; the path was checked by liteAllowed
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	out.Header = req.Header.Clone()
	resp, err := p.hc.Do(out) //nolint:gosec // see above
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	p.mu.Lock()
	p.got = append(p.got, &Exchange{Method: req.Method + " " + req.URL.Path, Status: resp.StatusCode, ContentType: resp.Header.Get("Content-Type"), req: body, resp: raw})
	p.mu.Unlock()
	for k, vs := range resp.Header {
		if k == "Content-Length" {
			continue
		}
		w.Header()[k] = vs
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(raw)
}

func (p *liteProxy) take() []*Exchange {
	p.mu.Lock()
	defer p.mu.Unlock()
	got := p.got
	p.got = nil
	return got
}

// lite records the read endpoints of an openccu-lite box at base.
func (r *run) lite(base, token string) error {
	target, err := url.Parse(base)
	if err != nil {
		return err
	}
	px := &liteProxy{target: target, hc: &http.Client{Timeout: time.Minute}}
	srv := httptest.NewServer(px)
	defer srv.Close()
	c, err := occulited.New(occulited.Config{BaseURL: srv.URL, Token: token})
	if err != nil {
		return err
	}
	step := func(name string, call func(ctx context.Context) error) {
		ctx, cancel := context.WithTimeout(r.ctx, callTimeout)
		err := call(ctx)
		cancel()
		for i, e := range px.take() {
			n := name
			if i > 0 {
				n = fmt.Sprintf("%s_%d", name, i+1)
			}
			r.collectBody(e.resp)
			r.keep(e, "occulited", "lite", n, e.Method, err)
		}
	}
	step("detect", func(ctx context.Context) error { _, err := c.Detect(ctx); return err })
	step("meta_version", func(ctx context.Context) error { _, err := c.MetaVersion(ctx); return err })
	step("auth_state", func(ctx context.Context) error { _, err := c.AuthState(ctx); return err })
	step("health", func(ctx context.Context) error { _, err := c.Health(ctx); return err })
	step("status", func(ctx context.Context) error { _, err := c.Status(ctx); return err })
	step("time", func(ctx context.Context) error { _, err := c.Time(ctx); return err })
	step("system_update", func(ctx context.Context) error { _, err := c.SystemUpdate(ctx); return err })
	step("backup_targets", func(ctx context.Context) error { _, err := c.BackupTargets(ctx); return err })
	step("service_messages", func(ctx context.Context) error { _, err := c.ServiceMessages(ctx); return err })
	step("groups", func(ctx context.Context) error { _, err := c.Groups(ctx); return err })
	step("group_types", func(ctx context.Context) error { _, err := c.GroupTypes(ctx); return err })
	step("upnp", func(ctx context.Context) error { _, err := c.UPnP(ctx); return err })
	step("snapshot", func(ctx context.Context) error { _, err := c.Snapshot(ctx); return err })
	step("objects", func(ctx context.Context) error { _, err := c.Objects(ctx, occulited.ObjectsQuery{}); return err })
	step("enums", func(ctx context.Context) error { _, err := c.Enums(ctx); return err })
	step("state", func(ctx context.Context) error { _, err := c.State(ctx, occulited.StateQuery{Limit: 25}); return err })
	var ifaces []occulited.RPCInterface
	step("interfaces", func(ctx context.Context) error { ifaces, err = c.Interfaces(ctx); return err })
	for _, in := range ifaces {
		if in.Protocol != "xmlrpc" && in.Protocol != "" {
			continue
		}
		xc, err := xmlrpc.NewClient(c.XMLRPCURL(in.Name), xmlrpc.WithHTTPClient(c.HTTPClient()), xmlrpc.WithInterface(in.Name), xmlrpc.WithResponseLimit(64<<20))
		if err != nil {
			return err
		}
		var devs value.Value
		step(in.Name+"_listDevices", func(ctx context.Context) error {
			r.guard("listDevices")
			devs, err = xc.Call(ctx, "listDevices")
			r.collect(devs)
			return err
		})
		if chs := channels(devs, 3); len(chs) > 0 {
			step(in.Name+"_paramset_descriptions", func(ctx context.Context) error {
				_, err := c.ParamsetDescriptions(ctx, in.Name, chs, "VALUES")
				return err
			})
		}
	}
	return nil
}

// collectBody records the identifying strings of a JSON answer and of a UPnP
// description; other bodies are walked by the protocol-specific collectors.
func (r *run) collectBody(b []byte) {
	var v any
	if json.Unmarshal(b, &v) == nil {
		r.collectJSON("", v)
		return
	}
	if d, err := occulited.ParseUPnP(bytes.NewReader(b)); err == nil {
		r.collectUPnP(d)
	}
}

// collectUPnP records the serial number, the end of the UDN, and every word of
// the friendly name and the model description that is not the manufacturer's or
// the model's name: the box puts its host name and its serial number there. They
// go straight to the mapper, because a serial number may be digits alone, which
// flush keeps.
func (r *run) collectUPnP(d occulited.UPnPDevice) {
	r.anon.Add(d.SerialNumber)
	if i := strings.LastIndexAny(d.UDN, ":_"); i >= 0 {
		// "uuid:<uuid>", or "uuid:upnp-BasicDevice-1_0-<serial>".
		r.anon.Add(strings.TrimPrefix(d.UDN[i+1:], "0-"))
	}
	for _, w := range strings.Fields(d.FriendlyName + " " + d.ModelDescription) {
		if w != d.Manufacturer && w != d.ModelName && len(w) > 2 {
			r.anon.Add(w)
		}
	}
}
