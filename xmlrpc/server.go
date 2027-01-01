// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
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
	answer int64
	refs   bool
}

// ServerOption configures a [Server].
type ServerOption func(*Server)

// WithLogger sets the logger for request-level diagnostics (decode
// failures, faults, write errors), all at debug level except a request from
// a browser and a response that cannot be encoded or is larger than the
// limit. The default discards everything.
func WithLogger(l *slog.Logger) ServerOption { return func(s *Server) { s.logger = l } }

// WithRequestLimit bounds the request body in bytes; a larger request is
// answered with HTTP 400. The default is [DefaultRequestLimit].
func WithRequestLimit(n int64) ServerOption { return func(s *Server) { s.limit = n } }

// WithAnswerLimit bounds the response document in bytes. The server stops
// encoding at the limit and answers a fault ([hmrpc.FaultGeneral]) instead.
// The default, also for zero or less, is [DefaultResponseLimit], the largest
// response a [Client] accepts unless told otherwise.
func WithAnswerLimit(n int64) ServerOption { return func(s *Server) { s.answer = n } }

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
	if s.answer <= 0 {
		s.answer = DefaultResponseLimit
	}
	return s
}

// fromBrowser reports whether h carries a header a browser adds to a POST a
// page makes: Origin, or Sec-Fetch-Site on a request it considers secure. A
// page cannot leave them out, and without this check any page open in the
// local network could make calls: the protocol has no authentication, and a
// cross-site POST of plain text needs no preflight.
//
// The Content-Type is no criterion: HmIP-RF and VirtualDevices send none
// (hmrpctest/golden/callback-xmlrpc, recorded in golden/index.json). rfd
// and hs485d send User-Agent, Host, Content-Type and Content-Length only
// (OpenCCU-Base src/libXmlRpc/src/XmlRpcClient.cpp:402-422).
func fromBrowser(h http.Header) bool {
	_, origin := h["Origin"]
	_, site := h["Sec-Fetch-Site"]
	return origin || site
}

// ServeHTTP implements [http.Handler]. A request that carries an Origin or a
// Sec-Fetch-Site header comes from a browser and is answered with HTTP 403;
// a program that means to serve browsers removes the two headers in a
// handler in front of this one. A handler error is answered as a
// fault through [hmrpc.FaultFrom]; a nil result as <nil/>.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if fromBrowser(r.Header) {
		// Warn, not Debug: whoever sent this expects the call to have run,
		// and a push channel that drops silently looks like a quiet one.
		s.logger.Warn("xmlrpc: request from a browser refused", slog.String("remote", r.RemoteAddr),
			slog.String("origin", clip.Name(r.Header.Get("Origin"))))
		http.Error(w, "requests from a browser are not served", http.StatusForbidden)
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
	result, err := s.dispatch(r, call)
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
	body, err := s.encode(resp, s.answer)
	if errors.Is(err, errAnswerTooLarge) {
		s.logger.Warn("xmlrpc: answer above the limit", slog.String("method", clip.Name(call.Method)), slog.Int64("limit", s.answer))
		body, err = s.encode(&MethodResponse{Fault: &hmrpc.Fault{
			Code: hmrpc.FaultGeneral, Message: fmt.Sprintf("answer exceeds %d bytes", s.answer),
		}}, DefaultResponseLimit)
	}
	if err != nil {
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

// dispatch calls the handler and turns a panic in it into a fault without
// the panic's text. net/http would close the connection without an answer,
// and rfd sends a call without an answer again (OpenCCU-Base
// src/libXmlRpc/src/XmlRpcClient.cpp:456-462).
func (s *Server) dispatch(r *http.Request, call *MethodCall) (result value.Value, err error) {
	defer func() {
		v := recover()
		if v == nil {
			return
		}
		if v == http.ErrAbortHandler { //nolint:errorlint // the sentinel panics as itself
			panic(v)
		}
		s.logger.Error("xmlrpc: handler panicked", slog.String("method", clip.Name(call.Method)),
			slog.String("remote", r.RemoteAddr), slog.String("panic", clip.Message(fmt.Sprint(v))),
			slog.String("stack", string(debug.Stack())))
		result, err = nil, &hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: "internal error"}
	}()
	return s.h.ServeRPC(r.Context(), call.Method, call.Params)
}

// errAnswerTooLarge ends the encoding of a response above the answer limit.
var errAnswerTooLarge = errors.New("xmlrpc: answer above the limit")

// encode returns the response document, or [errAnswerTooLarge] as soon as it
// has grown beyond limit bytes.
func (s *Server) encode(resp *MethodResponse, limit int64) (*bytes.Buffer, error) {
	w := &limitedBuffer{limit: limit}
	if err := encodeResponse(w, resp, s.refs); err != nil {
		return nil, err
	}
	return &w.buf, nil
}

// limitedBuffer is a buffer that refuses to grow beyond limit bytes.
type limitedBuffer struct {
	buf   bytes.Buffer
	limit int64
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if int64(b.buf.Len())+int64(len(p)) > b.limit {
		return 0, errAnswerTooLarge
	}
	return b.buf.Write(p)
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
