// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package main

import (
	"context"
	"net/http"
	"strings"
	"time"

	"sukramj.dev/go-hmrpc/rega"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// regaScripts are the only scripts the rega part sends. Each reads or
// computes; none touches an object of the CCU. Together they cover the
// answer shapes rega.Run tells apart: output and variables, ISO-8859-1
// text, escaping, a parse error and a runtime error.
var regaScripts = []struct{ name, script string }{
	{"run_arith", "var a = 1 + 2;\nWriteLine(a);\nvar s = \"x\";"},
	{"run_types", "integer i = 5; string t = \"abc\"; boolean b = true; real r = 1.5;"},
	{"run_latin1", "string u = \"äöüß\"; WriteLine(u);"},
	{"run_escape", "string t = \"<a&b>\"; WriteLine(\"<xml><exec>x</exec></xml>\");"},
	{"run_no_semicolon", "WriteLine(1)"},
	{"run_comment_last", "WriteLine(1); ! a trailing comment"},
	{"run_syntax_error", "WriteLine(;"},
	{"run_runtime_error", "WriteLine(\"a\"); var o = dom.GetObject(\"hmrpc-capture-missing\"); WriteLine(o.Name()); WriteLine(\"b\"); boolean reached = true;"},
	{"run_empty", ""},
}

// regaRuns sends every script of regaScripts through /tclrega.exe at
// base.
func (r *run) regaRuns(target, base string) {
	c, err := rega.NewClient(base, rega.WithHTTPClient(&http.Client{Transport: &r.rec, Timeout: time.Minute}),
		rega.WithBasicAuth(r.user, r.pass))
	if err != nil {
		panic(err)
	}
	for _, s := range regaScripts {
		ctx, cancel := context.WithTimeout(r.ctx, callTimeout)
		_, err := c.Run(ctx, s.script)
		cancel()
		r.keep(r.rec.take(), "rega", target, s.name, rega.Path, err)
	}
}

// tlsListMethods asks each XML-RPC endpoint for its method list, to record
// that the TLS ports answer as their plain counterparts do. ReGaHss's own
// XML-RPC port is among them: it serves the callback interface the
// interface processes call.
func (r *run) tlsListMethods(targets [][2]string) {
	for _, t := range targets {
		c, err := xmlrpc.NewClient(t[1], xmlrpc.WithHTTPClient(&http.Client{Transport: &r.rec, Timeout: time.Minute}),
			xmlrpc.WithBasicAuth(r.user, r.pass), xmlrpc.WithInterface(t[0]))
		if err != nil {
			panic(err)
		}
		name := "system.listMethods"
		if strings.HasPrefix(t[1], "https://") {
			name = "system.listMethods_tls"
		}
		r.guard("system.listMethods")
		ctx, cancel := context.WithTimeout(r.ctx, callTimeout)
		v, err := c.Call(ctx, "system.listMethods")
		cancel()
		r.keep(r.rec.take(), "xmlrpc", t[0], name, "system.listMethods", err)
		r.collect(v)
	}
}
