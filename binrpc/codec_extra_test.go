// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Codec tests for the encode and decode error branches: nil values,
// truncated bodies, bad tags and size limits.

package binrpc

import (
	"bytes"
	"errors"
	"math"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// --- WriteFault ---

func TestWriteFaultNilReturnError(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFault(&buf, nil); err == nil {
		t.Error("WriteFault(nil) should return error")
	}
}

func TestWriteFaultRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFault(&buf, &hmrpc.Fault{Code: 42, Message: "boom"}); err != nil {
		t.Fatalf("WriteFault: %v", err)
	}
	resp, err := ReadResponse(&buf)
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	if resp.Fault == nil {
		t.Fatal("expected fault in response")
	}
	if resp.Fault.Code != 42 || resp.Fault.Message != "boom" {
		t.Errorf("fault = %+v, want Code=42 Message=boom", resp.Fault)
	}
}

// --- WriteResponse nil value ---

func TestWriteResponseNilEncodeAsEmptyString(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteResponse(&buf, nil); err != nil {
		t.Fatalf("WriteResponse(nil): %v", err)
	}
	resp, err := ReadResponse(&buf)
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	s, err := value.AsString(resp.Value)
	if err != nil {
		t.Fatalf("AsString: %v", err)
	}
	if s != "" {
		t.Errorf("nil value round-tripped as %q, want empty string", s)
	}
}

// --- writeStruct: nil member value ---

func TestWriteRequestStructWithNilMemberFails(t *testing.T) {
	var buf bytes.Buffer
	err := WriteRequest(&buf, "method", []value.Value{
		value.Struct{Members: []value.Member{
			{Name: "field", Value: nil},
		}},
	})
	if err == nil {
		t.Error("nil struct member value should return error")
	}
}

// --- writeArray: nil element ---

func TestWriteRequestArrayWithNilElementFails(t *testing.T) {
	var buf bytes.Buffer
	err := WriteRequest(&buf, "method", []value.Value{
		value.Array{nil},
	})
	if err == nil {
		t.Error("nil array element should return error")
	}
}

// --- encodeDouble: NaN and Inf rejection ---

func TestEncodedoubleRejectsNaN(t *testing.T) {
	// NaN is produced by 0/0.
	nan := func() float64 { var x float64; return x / x }()
	_, _, err := encodeDouble(nan)
	if err == nil {
		t.Error("expected error for NaN")
	}
}

func TestEncodedoubleRejectsInf(t *testing.T) {
	// Twice the largest finite value is positive infinity.
	var inf float64
	inf = 1.7976931348623157e+308
	inf *= 2 // overflow to +Inf at runtime
	_, _, err := encodeDouble(inf)
	if err == nil {
		t.Error("expected error for +Inf")
	}
}

func TestEncodedoubleAcceptsZero(t *testing.T) {
	m, e, err := encodeDouble(0)
	if err != nil {
		t.Fatalf("encodeDouble(0): %v", err)
	}
	if m != 0 || e != 0 {
		t.Errorf("encodeDouble(0): got (%d,%d), want (0,0)", m, e)
	}
}

// --- ReadRequest: non-request message type ---

func TestReadRequestRejectsResponseMessage(t *testing.T) {
	// Build a valid response frame (type 0x01), then try to ReadRequest it.
	var buf bytes.Buffer
	if err := WriteResponse(&buf, value.Int(1)); err != nil {
		t.Fatalf("WriteResponse: %v", err)
	}
	_, err := ReadRequest(&buf)
	if err == nil {
		t.Error("ReadRequest should fail on a response-type message")
	}
}

// --- ReadRequest: trailing bytes after params ---

func TestReadRequestTrailingBytesAfterParams(t *testing.T) {
	// Build a request, then inject an extra byte in the payload.
	var buf bytes.Buffer
	if err := WriteRequest(&buf, "m", []value.Value{value.Int(1)}); err != nil {
		t.Fatalf("WriteRequest: %v", err)
	}
	raw := buf.Bytes()
	// Increase payload size by 1 and append a garbage byte.
	raw[7]++
	raw = append(raw, 0xFF)
	_, err := ReadRequest(bytes.NewReader(raw))
	if err == nil {
		t.Error("expected error due to trailing bytes in request payload")
	}
}

// --- readValue: unknown type tag ---

func TestReadResponseUnknownValueType(t *testing.T) {
	// Construct a response frame whose single-value payload has type tag 0xDEAD.
	//
	// Frame: marker(3) + msgType(1) + size(4) + typeTag(4).
	// type tag 0x0000DEAD → 4 bytes.
	payload := []byte{0x00, 0x00, 0xDE, 0xAD}
	frame := make([]byte, 0, 8+len(payload))
	frame = append(frame, 'B', 'i', 'n', msgTypeResponse, 0x00, 0x00, 0x00, byte(len(payload)))
	frame = append(frame, payload...)
	_, err := ReadResponse(bytes.NewReader(frame))
	if err == nil {
		t.Error("expected error for unknown value type tag in response")
	}
}

// --- readValue: double with truncated mantissa ---

func TestReadResponseDoubleTruncatedMantissa(t *testing.T) {
	// type_tag=typeDouble(4) + only 2 bytes instead of 4 for mantissa.
	payload := []byte{
		0x00, 0x00, 0x00, 0x04, // typeDouble
		0x00, 0x01, // only 2 bytes of mantissa (truncated)
	}
	frame := make([]byte, 0, 8+len(payload))
	frame = append(frame, 'B', 'i', 'n', msgTypeResponse, 0x00, 0x00, 0x00, byte(len(payload)))
	frame = append(frame, payload...)
	_, err := ReadResponse(bytes.NewReader(frame))
	if err == nil {
		t.Error("expected error for truncated double mantissa")
	}
}

// --- readValue: double whose mantissa/exponent compute to a non-finite value ---

// TestReadResponseDoubleInfRejected checks that a mantissa/exponent pair
// that overflows to +Inf is rejected rather than reaching the model,
// mirroring encodeDouble's write-side guard on the read path.
func TestReadResponseDoubleInfRejected(t *testing.T) {
	payload := []byte{
		0x00, 0x00, 0x00, 0x04, // typeDouble
		0x00, 0x00, 0x00, 0x01, // mantissa = 1
		0x7F, 0xFF, 0xFF, 0xFF, // exponent = math.MaxInt32 -> 2^exp overflows to +Inf
	}
	frame := make([]byte, 0, 8+len(payload))
	frame = append(frame, 'B', 'i', 'n', msgTypeResponse, 0x00, 0x00, 0x00, byte(len(payload)))
	frame = append(frame, payload...)
	_, err := ReadResponse(bytes.NewReader(frame))
	if err == nil {
		t.Error("expected error for a double that computes to +Inf")
	}
}

// TestReadResponseDoubleZeroMantissa: zero stays zero whatever its exponent.
func TestReadResponseDoubleZeroMantissa(t *testing.T) {
	payload := []byte{
		0x00, 0x00, 0x00, 0x04, // typeDouble
		0x00, 0x00, 0x00, 0x00, // a zero mantissa
		0x7F, 0xFF, 0xFF, 0xFF, // the largest exponent
	}
	frame := make([]byte, 0, 8+len(payload))
	frame = append(frame, 'B', 'i', 'n', msgTypeResponse, 0x00, 0x00, 0x00, byte(len(payload)))
	frame = append(frame, payload...)
	if got, err := ReadResponse(bytes.NewReader(frame)); err != nil || got.Value != value.Double(0) {
		t.Errorf("got %v, %v", got, err)
	}
}

// TestDoubleRangeEnds covers the ends of the float64 range and the exact
// powers of two, whose fraction is 0.5 as the firmware writes it.
func TestDoubleRangeEnds(t *testing.T) {
	for _, v := range []float64{
		math.MaxFloat64, -math.MaxFloat64, math.SmallestNonzeroFloat64,
		-math.SmallestNonzeroFloat64, 0x1p-1022, 0x1p-1040, 0x1p1023, 0x1p-29, 8, 1, 0.5, 21.5, -0.1,
	} {
		mant, exp, err := encodeDouble(v)
		if err != nil {
			t.Errorf("%g: %v", v, err)
			continue
		}
		if m := math.Abs(float64(mant)); m < 0x1p29 || m >= 0x1p30 {
			t.Errorf("%g: mantissa %d outside [2^29, 2^30)", v, mant)
		}
		var buf bytes.Buffer
		if err := writeValue(&buf, value.Double(v)); err != nil {
			t.Fatal(err)
		}
		r := &bytesReader{b: buf.Bytes()}
		got, err := readValue(r, 0)
		d, ok := got.(value.Double)
		if err != nil || !ok || math.Abs(float64(d)-v) > math.Abs(v)*0x1p-29 {
			t.Errorf("%g reads back as %v, %v (mantissa %d, exponent %d)", v, got, err, mant, exp)
		}
	}
}

// --- readValue: array with truncated count field ---

func TestReadResponseArrayTruncatedCount(t *testing.T) {
	payload := []byte{
		0x00, 0x00, 0x01, 0x00, // typeArray
		0x00, 0x01, // only 2 bytes of count (truncated)
	}
	frame := make([]byte, 0, 8+len(payload))
	frame = append(frame, 'B', 'i', 'n', msgTypeResponse, 0x00, 0x00, 0x00, byte(len(payload)))
	frame = append(frame, payload...)
	_, err := ReadResponse(bytes.NewReader(frame))
	if err == nil {
		t.Error("expected error for truncated array count")
	}
}

// --- readValue: struct member value error ---

func TestReadResponseStructMemberValueError(t *testing.T) {
	// typeStruct + count=1 + member name "X" + member value with bad type tag.
	//
	// typeStruct (4) + count (4) + name_len (4) + 'X' (1) + bad_type_tag (4)
	payload := []byte{
		0x00, 0x00, 0x01, 0x01, // typeStruct
		0x00, 0x00, 0x00, 0x01, // count=1
		0x00, 0x00, 0x00, 0x01, // name len=1
		'X',                    // name
		0x00, 0x00, 0xFF, 0xFF, // bad type tag for member value
	}
	frame := make([]byte, 0, 8+len(payload))
	frame = append(frame, 'B', 'i', 'n', msgTypeResponse, 0x00, 0x00, 0x00, byte(len(payload)))
	frame = append(frame, payload...)
	_, err := ReadResponse(bytes.NewReader(frame))
	if err == nil {
		t.Error("expected error for bad struct member value type tag")
	}
}

// --- readValue: bool truncated ---

func TestReadResponseBoolTruncated(t *testing.T) {
	payload := []byte{
		0x00, 0x00, 0x00, 0x02, // typeBool — no value byte follows
	}
	frame := make([]byte, 0, 8+len(payload))
	frame = append(frame, 'B', 'i', 'n', msgTypeResponse, 0x00, 0x00, 0x00, byte(len(payload)))
	frame = append(frame, payload...)
	_, err := ReadResponse(bytes.NewReader(frame))
	if err == nil {
		t.Error("expected error for truncated bool value")
	}
}

// --- readValue: int truncated ---

func TestReadResponseIntTruncated(t *testing.T) {
	payload := []byte{
		0x00, 0x00, 0x00, 0x01, // typeInt — no int32 value follows
	}
	frame := make([]byte, 0, 8+len(payload))
	frame = append(frame, 'B', 'i', 'n', msgTypeResponse, 0x00, 0x00, 0x00, byte(len(payload)))
	frame = append(frame, payload...)
	_, err := ReadResponse(bytes.NewReader(frame))
	if err == nil {
		t.Error("expected error for truncated int value")
	}
}

// --- readNValues: array count exceeds remaining ---

func TestReadResponseArrayCountExceedsRemaining(t *testing.T) {
	// The payload ends after the count, so no element can follow.
	payload := []byte{
		0x00, 0x00, 0x01, 0x00, // typeArray
		0x10, 0x00, 0x00, 0x00, // count = 0x10000000 (too large for remaining)
	}
	frame := make([]byte, 0, 8+len(payload))
	frame = append(frame, 'B', 'i', 'n', msgTypeResponse, 0x00, 0x00, 0x00, byte(len(payload)))
	frame = append(frame, payload...)
	_, err := ReadResponse(bytes.NewReader(frame))
	if err == nil {
		t.Error("expected error: array count exceeds remaining bytes")
	}
}

// --- readN: length exceeds the payload ---

func TestReadResponseStringLengthExceedsPayload(t *testing.T) {
	// The length converts to a negative int on a 32-bit build and to a
	// huge positive one on a 64-bit build; readN refuses both.
	payload := []byte{
		0x00, 0x00, 0x00, 0x03, // typeString
		0xFF, 0xFF, 0xFF, 0xFF, // length = 4294967295 (huge)
	}
	frame := make([]byte, 0, 8+len(payload))
	frame = append(frame, 'B', 'i', 'n', msgTypeResponse, 0x00, 0x00, 0x00, byte(len(payload)))
	frame = append(frame, payload...)
	_, err := ReadResponse(bytes.NewReader(frame))
	if err == nil {
		t.Error("expected error for oversize string length")
	}
}

// --- ReadResponse: fault with bad faultCode member ---

func TestReadResponseFaultMissingFaultCode(t *testing.T) {
	// Build a fault frame whose struct payload is missing the faultCode member.
	// We encode a fault-typed frame (0xFF) that contains a struct with only
	// faultString, so value.Field finds no faultCode.
	var buf bytes.Buffer
	// Hand-craft a fault frame with struct that only has faultString.
	badFault := value.Struct{Members: []value.Member{
		{Name: "faultString", Value: value.String("oops")},
		// faultCode is missing
	}}
	var payload bytes.Buffer
	if err := writeValue(&payload, badFault); err != nil {
		t.Fatalf("writeValue: %v", err)
	}
	frame := make([]byte, 0, 8+payload.Len())
	frame = append(frame, 'B', 'i', 'n', msgTypeFault)
	pSize := uint32(payload.Len()) //nolint:gosec // payload.Len() is always non-negative so the conversion is safe
	frame = append(frame, byte(pSize>>24), byte(pSize>>16), byte(pSize>>8), byte(pSize))
	frame = append(frame, payload.Bytes()...)
	_, err := ReadResponse(bytes.NewReader(frame))
	// value.Field fails because faultCode is absent.
	if err == nil {
		buf.Reset()
		t.Error("expected error for fault missing faultCode member")
	}
}

// --- readNValues: parameter count exceeds remaining ---

func TestReadRequestParamCountExceedsRemaining(t *testing.T) {
	// The parameter count after the method name exceeds the bytes left,
	// of which there are none.
	//
	// Method "m" = length(1=00000001) + 'm' = 5 bytes.
	// Then param count = 0x7FFFFFFF (huge positive) = 4 bytes.
	// Total payload = 9 bytes.
	payload := []byte{
		0x00, 0x00, 0x00, 0x01, 'm', // method "m"
		0x7F, 0xFF, 0xFF, 0xFF, // param count way too large
	}
	frame := make([]byte, 0, 8+len(payload))
	frame = append(frame, 'B', 'i', 'n', msgTypeRequest, 0x00, 0x00, 0x00, byte(len(payload)))
	frame = append(frame, payload...)
	_, err := ReadRequest(bytes.NewReader(frame))
	if err == nil {
		t.Error("expected error: param count exceeds remaining bytes")
	}
}

// --- readRawString: truncated ---

func TestReadResponseTruncatedString(t *testing.T) {
	// A response that claims string length 100 but only has 4 bytes.
	// typeTag(string=3) + length(100) + 4 bytes of actual data.
	payload := []byte{
		0x00, 0x00, 0x00, 0x03, // typeString
		0x00, 0x00, 0x00, 0x64, // length=100
		'h', 'e', 'l', 'l', // only 4 bytes
	}
	frame := make([]byte, 0, 8+len(payload))
	frame = append(frame, 'B', 'i', 'n', msgTypeResponse, 0x00, 0x00, 0x00, byte(len(payload)))
	frame = append(frame, payload...)
	_, err := ReadResponse(bytes.NewReader(frame))
	if err == nil {
		t.Error("expected error: string payload truncated")
	}
}

// --- readFrame: payload size exceeds MaxMessageSize ---

func TestReadResponseOversizedPayload(t *testing.T) {
	// Declare a payload of MaxMessageSize+1 bytes.
	bigSize := uint32(MaxMessageSize + 1)
	frame := []byte{
		'B', 'i', 'n', msgTypeResponse,
		byte(bigSize >> 24), byte(bigSize >> 16), byte(bigSize >> 8), byte(bigSize),
	}
	_, err := ReadResponse(bytes.NewReader(frame))
	if err == nil {
		t.Error("expected error for oversized payload")
	}
}

// --- writeFrame: payload too large ---

func TestWriteFrameOversizedPayloadReturnsError(t *testing.T) {
	// writeFrame is unexported, but we can trigger it via WriteResponse with
	// a big enough param count to exceed MaxMessageSize — actually simpler is
	// to construct a huge string.
	//
	// 10 MiB + 1 byte string → exceeds MaxMessageSize (10 MiB).
	bigStr := make([]byte, int(MaxMessageSize)+1)
	var buf bytes.Buffer
	if err := WriteResponse(&buf, value.String(string(bigStr))); err == nil {
		t.Error("expected error: payload exceeds MaxMessageSize")
	}
}

// Every decode failure about the bytes themselves is a protocol violation
// a caller can match; a reader that runs dry is not.
func TestDecodeErrorsWrapErrMalformed(t *testing.T) {
	t.Parallel()
	cases := map[string][]byte{
		"bad marker":       []byte("Xin\x01\x00\x00\x00\x00"),
		"unknown type":     {'B', 'i', 'n', 0x77, 0, 0, 0, 0},
		"over limit":       {'B', 'i', 'n', 0x01, 0xFF, 0xFF, 0xFF, 0xFF},
		"unknown tag":      buildFrame(msgTypeResponse, []byte{0, 0, 0xDE, 0xAD}),
		"truncated body":   buildFrame(msgTypeResponse, []byte{0, 0, 0, 1, 0}),
		"fault not struct": buildFrame(msgTypeFault, []byte{0, 0, 0, 1, 0, 0, 0, 1}),
		"empty response":   buildFrame(msgTypeResponse, nil),
	}
	for name, frame := range cases {
		if _, err := ReadResponse(bytes.NewReader(frame)); !errors.Is(err, hmrpc.ErrMalformed) {
			t.Errorf("%s: err = %v, want ErrMalformed", name, err)
		}
	}
	if _, err := ReadRequest(bytes.NewReader(buildFrame(msgTypeResponse, nil))); !errors.Is(err, hmrpc.ErrMalformed) {
		t.Errorf("response read as request: err = %v, want ErrMalformed", err)
	}
	for name, frame := range map[string][]byte{
		"short header":  {'B', 'i'},
		"short payload": {'B', 'i', 'n', 0x01, 0, 0, 0, 8, 1},
	} {
		_, err := ReadResponse(bytes.NewReader(frame))
		if err == nil || errors.Is(err, hmrpc.ErrMalformed) {
			t.Errorf("%s: err = %v, want a reader error without ErrMalformed", name, err)
		}
	}
}

func TestEncodeRefusesUnsupportedAndNonFiniteValuesWithSentinels(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	if err := WriteResponse(&buf, value.DateTime(time.Unix(1<<32, 0))); !errors.Is(err, hmrpc.ErrUnsupported) {
		t.Errorf("DateTime after 2106: err = %v, want ErrUnsupported", err)
	}
	if err := WriteResponse(&buf, value.Double(math.Inf(1))); !errors.Is(err, value.ErrUnrepresentable) {
		t.Errorf("Inf: err = %v, want value.ErrUnrepresentable", err)
	}
	if err := WriteFault(&buf, &hmrpc.Fault{Code: 1 << 40}); err == nil {
		t.Error("fault code outside int32 was encoded")
	}
	if err := WriteRequest(&buf, "m", []value.Value{value.Struct{Members: []value.Member{{Name: "€", Value: value.Int(1)}}}}); !errors.Is(err, hmrpc.ErrUnencodableString) {
		t.Errorf("member name: err = %v, want ErrUnencodableString", err)
	}
}

func TestReadResponseDecodesAFaultIntoHmrpcFault(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	if err := WriteFault(&buf, &hmrpc.Fault{Code: hmrpc.FaultUnknownParamset, Message: "Unknown paramset"}); err != nil {
		t.Fatal(err)
	}
	resp, err := ReadResponse(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Value != nil || resp.Fault == nil || resp.Fault.Code != hmrpc.FaultUnknownParamset {
		t.Fatalf("resp = %+v", resp)
	}
}

func TestReadResponseFaultWithoutFaultStringIsMalformed(t *testing.T) {
	t.Parallel()
	var payload bytes.Buffer
	if err := writeValue(&payload, value.Struct{Members: []value.Member{{Name: "faultCode", Value: value.Int(-1)}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadResponse(bytes.NewReader(buildFrame(msgTypeFault, payload.Bytes()))); !errors.Is(err, hmrpc.ErrMalformed) {
		t.Fatalf("err = %v, want ErrMalformed", err)
	}
}
