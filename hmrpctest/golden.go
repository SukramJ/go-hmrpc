// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package hmrpctest carries what a test of Homematic RPC code needs: the
// golden corpus of wire exchanges captured from live CCUs and an
// openccu-lite box.
//
// Every fixture is the peer's bytes as they came off the wire, with the
// identifying strings (addresses, serials, names, the host, the session id;
// not numbers or strings below three characters) replaced by pseudonyms of
// the same length and character classes, so lengths and charsets stay valid;
// credentials are replaced outright. The corpus is written by cmd/hmrpc-capture, which issues read calls only,
// except one guarded setValue on and off on a switch channel sanctioned
// for live tests (the write_* exchanges of HmIP-RF) and, on a CCU set aside
// for testing, init and ping to record the callbacks the interface
// processes send (protocols callback-xmlrpc and callback-binrpc, where the
// request is the process's and the response this module's), CUxD's
// virtual test devices switched and set back, and read-only ReGa scripts
// through /tclrega.exe (protocol rega).
package hmrpctest

import (
	"bytes"
	"compress/gzip"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"strings"
)

//go:embed golden
var golden embed.FS

// Exchange is one captured request and its answer.
type Exchange struct {
	// Name identifies the exchange within its target, e.g. "listDevices" or
	// "fault_unknown_device".
	Name string `json:"name"`
	// Protocol is "xmlrpc", "binrpc", "jsonrpc", "occulited", "rega",
	// "callback-xmlrpc" or "callback-binrpc".
	Protocol string `json:"protocol"`
	// Target is the interface process (BidCoS-RF, HmIP-RF, VirtualDevices,
	// CUxD, ReGaHss), "api" for the JSON-RPC API, or "lite" for an
	// openccu-lite box.
	Target string `json:"target"`
	// Method is the RPC method sent.
	Method string `json:"method"`
	// Status is the HTTP status of the answer; 0 for BIN-RPC.
	Status int `json:"status,omitempty"`
	// ContentType is the answer's Content-Type header, or for a callback the
	// request's, empty when the peer sent none.
	ContentType string `json:"content_type,omitempty"`
	// Error classifies the call's outcome as the capturing client saw it:
	// "fault <code>", "json-rpc error <code>", a sentinel's text, or empty
	// on success.
	Error string `json:"error,omitempty"`
	// AtMillis is set on the exchanges of a timed callback probe only: the
	// milliseconds from the probe round's first init request to the
	// arrival of a callback request, or of a control call's answer. It
	// orders a round's callbacks against its init answer.
	AtMillis *int64 `json:"at_ms,omitempty"`

	RequestPath  string `json:"request"`
	ResponsePath string `json:"response"`
}

// Exchanges returns the index of the golden corpus, sorted by request path.
func Exchanges() ([]Exchange, error) { return exchanges(Golden()) }

func exchanges(fsys fs.FS) ([]Exchange, error) {
	raw, err := fs.ReadFile(fsys, "index.json")
	if err != nil {
		return nil, err
	}
	var out []Exchange
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("golden index: %w", err)
	}
	return out, nil
}

// Request returns the request bytes of e.
func (e Exchange) Request() ([]byte, error) { return read(Golden(), e.RequestPath) }

// Response returns the response bytes of e, decompressed when stored
// gzipped. An empty answer is an empty slice.
func (e Exchange) Response() ([]byte, error) { return read(Golden(), e.ResponsePath) }

func read(fsys fs.FS, path string) ([]byte, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := fs.ReadFile(fsys, path)
	if err != nil {
		return nil, err
	}
	if !strings.HasSuffix(path, ".gz") {
		return raw, nil
	}
	zr, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	out, err := io.ReadAll(zr)
	if cerr := zr.Close(); err == nil {
		err = cerr
	}
	return out, err
}

// goldenRoot is the corpus with the embedding directory stripped.
var goldenRoot = mustSub(golden, "golden")

func mustSub(fsys fs.FS, dir string) fs.FS {
	sub, err := fs.Sub(fsys, dir)
	if err != nil {
		// invariant: dir is a valid path, the embedded directory itself.
		panic(err)
	}
	return sub
}

// Golden returns the corpus as a file system rooted at the index.
func Golden() fs.FS { return goldenRoot }
