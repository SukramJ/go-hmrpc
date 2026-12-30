// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package binrpc

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/latin1"
	"sukramj.dev/go-hmrpc/value"
)

// Request is a decoded BIN-RPC request.
type Request struct {
	Method string
	Params []value.Value
}

// Response is a decoded BIN-RPC response: exactly one of Value and Fault
// is set.
type Response struct {
	Value value.Value
	Fault *hmrpc.Fault
}

// ReadRequest reads one BIN-RPC request from r. It consumes at most the
// 8-byte header plus [MaxMessageSize] bytes; any deadline on r is the
// caller's.
func ReadRequest(r io.Reader) (*Request, error) {
	return readRequest(r, MaxMessageSize)
}

// ReadResponse reads one BIN-RPC response or fault from r, within the same
// bound as [ReadRequest]. A fault is returned as [Response.Fault], not as
// an error.
func ReadResponse(r io.Reader) (*Response, error) {
	return readResponse(r, MaxMessageSize)
}

func readRequest(r io.Reader, limit int64) (*Request, error) {
	msgType, payload, err := readFrame(r, limit)
	if err != nil {
		return nil, err
	}
	if msgType != msgTypeRequest {
		return nil, malformed("expected request (0x%02X), got message type 0x%02X", msgTypeRequest, msgType)
	}
	pr := &bytesReader{b: payload}
	method, err := readRawString(pr)
	if err != nil {
		return nil, fmt.Errorf("read method: %w", err)
	}
	count, err := pr.uint32()
	if err != nil {
		return nil, fmt.Errorf("read parameter count: %w", err)
	}
	params, err := readNValues(pr, int(count), 0)
	if err != nil {
		return nil, err
	}
	if pr.remaining() != 0 {
		return nil, malformed("%d trailing bytes after request payload", pr.remaining())
	}
	return &Request{Method: method, Params: params}, nil
}

func readResponse(r io.Reader, limit int64) (*Response, error) {
	msgType, payload, err := readFrame(r, limit)
	if err != nil {
		return nil, err
	}
	pr := &bytesReader{b: payload}
	switch msgType {
	case msgTypeResponse:
		v, err := readValue(pr, 0)
		if err != nil {
			return nil, err
		}
		if pr.remaining() != 0 {
			return nil, malformed("%d trailing bytes after response payload", pr.remaining())
		}
		return &Response{Value: v}, nil
	case msgTypeFault:
		v, err := readValue(pr, 0)
		if err != nil {
			return nil, fmt.Errorf("read fault: %w", err)
		}
		code, err := value.Field[value.Int](v, "faultCode")
		if err != nil {
			return nil, malformed("fault: %v", err)
		}
		msg, err := value.Field[value.String](v, "faultString")
		if err != nil {
			return nil, malformed("fault: %v", err)
		}
		return &Response{Fault: &hmrpc.Fault{Code: hmrpc.FaultCode(code), Message: string(msg)}}, nil
	default:
		return nil, malformed("unexpected message type 0x%02X", msgType)
	}
}

// readFrame validates the header and returns the message type and payload.
// An error from r is returned without [hmrpc.ErrMalformed]: a peer that
// closes mid-frame is a transport failure, not a protocol violation.
func readFrame(r io.Reader, limit int64) (msgType uint8, payload []byte, err error) {
	var hdr [headerSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, fmt.Errorf("binrpc: read header: %w", err)
	}
	if string(hdr[:3]) != marker {
		return 0, nil, malformed("bad marker %q", hdr[:3])
	}
	msgType = hdr[3]
	size := binary.BigEndian.Uint32(hdr[4:])
	if int64(size) > limit {
		return 0, nil, malformed("payload size %d exceeds limit %d", size, limit)
	}
	// Grow the buffer with the bytes that actually arrive rather than
	// committing the declared size up front. A crafted 8-byte header can
	// claim the full limit while sending no body; make([]byte, size) would
	// zero-allocate all of it per connection before the first payload byte
	// is read, so N stalled connections would pin N times the limit.
	// io.CopyN reads in bounded chunks and fails if fewer than size bytes
	// arrive, so a lying header costs only initialPayloadCap until real
	// bytes back the claim.
	var buf bytes.Buffer
	buf.Grow(int(min(int64(size), initialPayloadCap)))
	if _, err := io.CopyN(&buf, r, int64(size)); err != nil {
		return 0, nil, fmt.Errorf("binrpc: read payload: %w", err)
	}
	return msgType, buf.Bytes(), nil
}

// readValue reads one type-tagged value. depth tracks array and struct
// nesting; past [MaxDecodeDepth] it fails instead of recursing further.
func readValue(r *bytesReader, depth int) (value.Value, error) {
	if depth > MaxDecodeDepth {
		return nil, malformed("nesting exceeds max depth %d", MaxDecodeDepth)
	}
	tag, err := r.uint32()
	if err != nil {
		return nil, fmt.Errorf("read type tag: %w", err)
	}
	switch tag {
	case typeInt:
		n, err := r.uint32()
		if err != nil {
			return nil, err
		}
		return value.Int(int32(n)), nil //nolint:gosec // the wire carries a two's-complement i32
	case typeBool:
		b, err := r.readN(1)
		if err != nil {
			return nil, err
		}
		return value.Bool(b[0] != 0), nil
	case typeString:
		s, err := readRawString(r)
		if err != nil {
			return nil, err
		}
		return value.String(s), nil
	case typeDouble:
		return readDouble(r)
	case typeDateTime:
		sec, err := r.uint32()
		if err != nil {
			return nil, err
		}
		return value.DateTime(time.Unix(int64(sec), 0).UTC()), nil
	case typeBinary:
		n, err := r.uint32()
		if err != nil {
			return nil, err
		}
		b, err := r.readN(int(n))
		if err != nil {
			return nil, err
		}
		return value.Base64(bytes.Clone(b)), nil
	case typeArray:
		count, err := r.uint32()
		if err != nil {
			return nil, err
		}
		vs, err := readNValues(r, int(count), depth+1)
		if err != nil {
			return nil, err
		}
		return value.Array(vs), nil
	case typeStruct:
		return readStruct(r, depth)
	default:
		return nil, malformed("unknown value type tag 0x%X", tag)
	}
}

func readDouble(r *bytesReader) (value.Value, error) {
	um, err := r.uint32()
	if err != nil {
		return nil, err
	}
	ue, err := r.uint32()
	if err != nil {
		return nil, err
	}
	mant, exp := int32(um), int32(ue) //nolint:gosec // the wire carries two's-complement i32s
	f := math.Ldexp(float64(mant)/mantissaScale, int(exp))
	// A crafted or malfunctioning peer can drive this computation
	// non-finite: a large exponent overflows to +/-Inf. The encoder refuses
	// such a value; the decoder does too, so a non-finite value never reaches a caller that
	// would fail to serialise it further on.
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, malformed("non-finite double (mantissa=%d exponent=%d)", mant, exp)
	}
	return value.Double(f), nil
}

func readStruct(r *bytesReader, depth int) (value.Value, error) {
	count, err := r.uint32()
	if err != nil {
		return nil, err
	}
	// int(count) can wrap negative on 32-bit builds for count > 2^31;
	// claim refuses that too.
	n := int(count)
	if !r.claim(n, minMemberWireBytes) {
		return nil, malformed("struct member count %d exceeds remaining %d bytes", count, r.unclaimed())
	}
	members := make([]value.Member, n)
	for i := range n {
		r.claimed -= minMemberWireBytes
		name, err := readRawString(r)
		if err != nil {
			return nil, fmt.Errorf("struct member %d name: %w", i, err)
		}
		val, err := readValue(r, depth+1)
		if err != nil {
			return nil, fmt.Errorf("struct member %d value: %w", i, err)
		}
		members[i] = value.Member{Name: name, Value: val}
	}
	return value.Struct{Members: members}, nil
}

func readNValues(r *bytesReader, n, depth int) ([]value.Value, error) {
	if !r.claim(n, minValueWireBytes) {
		return nil, malformed("value count %d exceeds remaining %d bytes", n, r.unclaimed())
	}
	out := make([]value.Value, n)
	for i := range n {
		r.claimed -= minValueWireBytes
		v, err := readValue(r, depth)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// readRawString reads `<length:u32><ISO-8859-1 bytes>`.
func readRawString(r *bytesReader) (string, error) {
	length, err := r.uint32()
	if err != nil {
		return "", err
	}
	raw, err := r.readN(int(length))
	if err != nil {
		return "", err
	}
	return latin1.Decode(raw), nil
}

// malformed returns a protocol-violation error wrapping [hmrpc.ErrMalformed].
// The arguments are any because they are fmt arguments.
func malformed(format string, args ...any) error {
	return fmt.Errorf("binrpc: %w: %s", hmrpc.ErrMalformed, fmt.Sprintf(format, args...))
}

// bytesReader reads a decoded payload and keeps account of the bytes that
// declared counts have claimed.
type bytesReader struct {
	b   []byte
	off int
	// claimed is the smallest number of bytes the elements still to be read
	// of every open array and struct take on the wire.
	claimed int
}

// claim reserves the bytes that n elements of at least size bytes each need,
// before a slice for them is allocated; the caller gives an element's share
// back as it starts to read it. It refuses a count the unclaimed bytes
// cannot hold. The bytes an element claims belong to it alone, so the slices
// of all open containers together stay in proportion to the payload however
// deep they nest: checked against the remaining bytes only, every level could
// declare the whole rest again.
func (r *bytesReader) claim(n, size int) bool {
	if n < 0 || n > r.unclaimed()/size {
		return false
	}
	r.claimed += n * size
	return true
}

// unclaimed returns how many of the remaining bytes no open container needs.
func (r *bytesReader) unclaimed() int { return max(r.remaining()-r.claimed, 0) }

func (r *bytesReader) uint32() (uint32, error) {
	b, err := r.readN(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b), nil
}

func (r *bytesReader) readN(n int) ([]byte, error) {
	if n < 0 {
		return nil, malformed("negative read length %d", n)
	}
	// Compare against remaining() rather than r.off+n: on 32-bit builds a
	// large n (from a truncated uint32 length) can make r.off+n overflow
	// negative and slip past the bound into an out-of-range slice panic.
	if n > r.remaining() {
		return nil, malformed("truncated: need %d bytes, have %d", n, r.remaining())
	}
	out := r.b[r.off : r.off+n]
	r.off += n
	return out, nil
}

func (r *bytesReader) remaining() int { return len(r.b) - r.off }
