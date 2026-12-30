// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/clip"
	"sukramj.dev/go-hmrpc/value"
)

// DefaultRequestLimit bounds a request body the [Server] reads. A CCU's
// batched event delivery stays well below it.
const DefaultRequestLimit = 10 * 1024 * 1024

// Server is an [http.Handler] that decodes XML-RPC calls and serves them
// through an [hmrpc.Handler], typically an [hmrpc.Mux]. Mount it where the
// remote sends its calls; routing between several endpoints is the
// embedding application's.
type Server struct {
	h      hmrpc.Handler
	logger *slog.Logger
	limit  int64
	refs   bool
}

// ServerOption configures a [Server].
type ServerOption func(*Server)

// WithLogger sets the logger for request-level diagnostics (decode
// failures, faults, write errors), all at debug level except a response
// that cannot be encoded. The default discards everything.
func WithLogger(l *slog.Logger) ServerOption { return func(s *Server) { s.logger = l } }

// WithRequestLimit bounds the request body in bytes; a larger request is
// answered with HTTP 400. The default is [DefaultRequestLimit].
func WithRequestLimit(n int64) ServerOption { return func(s *Server) { s.limit = n } }

// WithResponseCharacterReferences makes the server write a rune outside
// ISO-8859-1 as an XML numeric character reference (&#8364;) instead of
// answering HTTP 500. A simulator that holds strings a client stored in
// UTF-8 answers them losslessly this way.
func WithResponseCharacterReferences() ServerOption { return func(s *Server) { s.refs = true } }

// NewServer returns a Server serving h.
func NewServer(h hmrpc.Handler, opts ...ServerOption) *Server {
	s := &Server{h: h, limit: DefaultRequestLimit}
	for _, o := range opts {
		o(s)
	}
	if s.logger == nil {
		s.logger = slog.New(slog.DiscardHandler)
	}
	if s.limit <= 0 {
		s.limit = DefaultRequestLimit
	}
	return s
}

// ServeHTTP implements [http.Handler]. A handler error is answered as a
// fault through [hmrpc.FaultFrom]; a nil result as <nil/>.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.limit))
	if err != nil {
		s.logger.Debug("xmlrpc: read request", slog.String("remote", r.RemoteAddr), slog.Any("err", err))
		http.Error(w, "request too large or unreadable", http.StatusBadRequest)
		return
	}
	call, err := DecodeCall(bytes.NewReader(raw))
	if err != nil {
		// The answer is a fixed text: the error quotes the request, and the
		// detail belongs in the log.
		s.logger.Debug("xmlrpc: decode request", slog.String("remote", r.RemoteAddr),
			slog.String("err", clip.Message(err.Error())))
		http.Error(w, "decode request failed", http.StatusBadRequest)
		return
	}
	result, err := s.h.ServeRPC(r.Context(), call.Method, call.Params)
	if errors.Is(err, hmrpc.ErrDropConnection) {
		s.dropConnection(w, call.Method)
		return
	}
	resp := &MethodResponse{}
	if err != nil {
		resp.Fault = hmrpc.FaultFrom(err)
		s.logger.Debug("xmlrpc: fault", slog.String("method", clip.Name(call.Method)),
			slog.Int("code", int(resp.Fault.Code)), slog.String("message", clip.Message(resp.Fault.Message)))
	} else {
		if result == nil {
			result = value.Nil{}
		}
		resp.Params = []value.Value{result}
	}
	var body bytes.Buffer
	if err := encodeResponse(&body, resp, s.refs); err != nil {
		s.logger.Error("xmlrpc: encode response", slog.String("method", clip.Name(call.Method)), slog.Any("err", err))
		http.Error(w, "encode response failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/xml; charset=ISO-8859-1")
	// The length is always sent: net/http would switch an answer of more
	// than about 2 KiB to chunked encoding, and rfd's and hs485d's client
	// drops an answer without Content-length (OpenCCU-Base
	// src/libXmlRpc/src/XmlRpcClient.cpp:507-510), so a listDevices answer
	// of a few devices with their channels would count as failed and the
	// process would announce nothing (src/libhsscomm/HSSManager.cpp:282).
	w.Header().Set("Content-Length", strconv.Itoa(body.Len()))
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(body.Bytes()); err != nil {
		s.logger.Debug("xmlrpc: write response", slog.String("remote", r.RemoteAddr), slog.Any("err", err))
	}
}

// dropConnection closes the connection under w without writing a response,
// for a handler that returned [hmrpc.ErrDropConnection]. A connection that
// cannot be taken over (HTTP/2) has its stream reset through
// [http.ErrAbortHandler], the abort net/http provides for this, which it
// neither logs nor answers.
func (s *Server) dropConnection(w http.ResponseWriter, method string) {
	s.logger.Debug("xmlrpc: dropping connection", slog.String("method", clip.Name(method)))
	conn, _, err := http.NewResponseController(w).Hijack()
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	_ = conn.Close()
}
