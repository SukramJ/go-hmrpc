// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package binrpc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/latin1"
	"sukramj.dev/go-hmrpc/value"
)

// WriteRequest writes one BIN-RPC request frame to w. The frame is built in
// memory first, so an encoding error writes nothing.
func WriteRequest(w io.Writer, method string, params []value.Value) error {
	if method == "" {
		return errors.New("binrpc: WriteRequest: empty method")
	}
	var payload bytes.Buffer
	if err := writeRawString(&payload, method); err != nil {
		return fmt.Errorf("binrpc: encode method: %w", err)
	}
	if err := writeParamArray(&payload, params); err != nil {
		return err
	}
	return writeFrame(w, msgTypeRequest, payload.Bytes())
}

// WriteResponse writes one BIN-RPC response frame carrying v to w. A nil v
// is sent as an empty string, as [value.Nil] is: BIN-RPC has no nil tag.
func WriteResponse(w io.Writer, v value.Value) error {
	if v == nil {
		v = value.Nil{}
	}
	var payload bytes.Buffer
	if err := writeValue(&payload, v); err != nil {
		return err
	}
	return writeFrame(w, msgTypeResponse, payload.Bytes())
}

// WriteFault writes one BIN-RPC fault frame to w: a struct with faultCode
// first and faultString second.
func WriteFault(w io.Writer, f *hmrpc.Fault) error {
	if f == nil {
		return errors.New("binrpc: WriteFault: nil fault")
	}
	if f.Code < math.MinInt32 || f.Code > math.MaxInt32 {
		return fmt.Errorf("binrpc: fault code %d outside int32", f.Code)
	}
	payloadStruct := value.Struct{Members: []value.Member{
		{Name: "faultCode", Value: value.Int(int32(f.Code))},
		{Name: "faultString", Value: value.String(f.Message)},
	}}
	var payload bytes.Buffer
	if err := writeValue(&payload, payloadStruct); err != nil {
		return err
	}
	return writeFrame(w, msgTypeFault, payload.Bytes())
}

// writeFrame writes the 8-byte header and the payload.
func writeFrame(w io.Writer, msgType uint8, payload []byte) error {
	if int64(len(payload)) > MaxMessageSize {
		return fmt.Errorf("binrpc: payload of %d bytes exceeds %d", len(payload), MaxMessageSize)
	}
	header := make([]byte, 0, headerSize)
	header = append(header, marker...)
	header = append(header, msgType)
	header = binary.BigEndian.AppendUint32(header, uint32(len(payload))) //nolint:gosec // bounded by MaxMessageSize above
	if _, err := w.Write(header); err != nil {
		return fmt.Errorf("binrpc: write header: %w", err)
	}
	if _, err := w.Write(payload); err != nil {
		return fmt.Errorf("binrpc: write payload: %w", err)
	}
	return nil
}

// writeParamArray writes `<count:u32><value>*`.
func writeParamArray(w io.Writer, params []value.Value) error {
	if err := binary.Write(w, binary.BigEndian, uint32(len(params))); err != nil { //nolint:gosec // a slice length fits u32 for any frame under MaxMessageSize
		return fmt.Errorf("binrpc: write parameter count: %w", err)
	}
	for i, p := range params {
		if p == nil {
			return fmt.Errorf("binrpc: parameter %d is nil", i)
		}
		if err := writeValue(w, p); err != nil {
			return fmt.Errorf("binrpc: parameter %d: %w", i, err)
		}
	}
	return nil
}

// writeValue writes `<typeTag:u32><body>` for v.
func writeValue(w io.Writer, v value.Value) error {
	switch x := v.(type) {
	case value.Nil:
		// BIN-RPC has no nil tag; an empty string stands in for it.
		return writeString(w, "")
	case value.Int:
		return writeInt(w, int32(x))
	case value.Bool:
		return writeBool(w, bool(x))
	case value.String:
		return writeString(w, string(x))
	case value.Double:
		return writeDouble(w, float64(x))
	case value.Struct:
		return writeStruct(w, x)
	case value.Array:
		return writeArray(w, x)
	case value.DateTime:
		return writeDateTime(w, x.Time())
	case value.Base64:
		return writeBinary(w, x)
	default:
		return fmt.Errorf("binrpc: unknown value type %T", v)
	}
}

// writeDateTime writes t as whole seconds since the Unix epoch in a u32,
// the form the firmware's libXmlRpc writes (timeToStream, OpenCCU-Base
// src/libXmlRpc/src/XmlRpcValue.cpp:895-903) and reads back as UTC
// (timeFromStream, :877-893). The firmware casts its time_t to u32
// unchecked; a time outside 1970-01-01 to 2106-02-07 has no u32 form and
// is refused here instead of wrapping. Fractions of a second are dropped.
func writeDateTime(w io.Writer, t time.Time) error {
	sec := t.Unix()
	if sec < 0 || sec > math.MaxUint32 {
		return fmt.Errorf("binrpc: %w: date-time %s is outside the u32 seconds range", hmrpc.ErrUnsupported, t.UTC().Format(time.RFC3339))
	}
	if err := binary.Write(w, binary.BigEndian, typeDateTime); err != nil {
		return err
	}
	return binary.Write(w, binary.BigEndian, uint32(sec))
}

// writeBinary writes b as a u32 length and the raw bytes; BIN-RPC carries
// binary data unencoded (binaryToStream and binaryFromStream, OpenCCU-Base
// src/libXmlRpc/src/XmlRpcValue.cpp:998-1010 and :976-995).
func writeBinary(w io.Writer, b []byte) error {
	if int64(len(b)) > MaxMessageSize {
		return fmt.Errorf("binrpc: %w: binary value of %d bytes exceeds %d", hmrpc.ErrMalformed, len(b), MaxMessageSize)
	}
	if err := binary.Write(w, binary.BigEndian, typeBinary); err != nil {
		return err
	}
	if err := binary.Write(w, binary.BigEndian, uint32(len(b))); err != nil { //nolint:gosec // bounded by MaxMessageSize above
		return err
	}
	_, err := w.Write(b)
	return err
}

func writeInt(w io.Writer, n int32) error {
	if err := binary.Write(w, binary.BigEndian, typeInt); err != nil {
		return err
	}
	return binary.Write(w, binary.BigEndian, n)
}

func writeBool(w io.Writer, b bool) error {
	if err := binary.Write(w, binary.BigEndian, typeBool); err != nil {
		return err
	}
	var byt uint8
	if b {
		byt = 1
	}
	return binary.Write(w, binary.BigEndian, byt)
}

func writeString(w io.Writer, s string) error {
	if err := binary.Write(w, binary.BigEndian, typeString); err != nil {
		return err
	}
	return writeRawString(w, s)
}

// writeRawString writes `<length:u32><ISO-8859-1 bytes>` with no type tag:
// the method name of a request, a struct member name, and the body of a
// string value. A rune outside ISO-8859-1 is refused with
// [hmrpc.ErrUnencodableString] before any byte of the value is written:
// the interface processes are ISO-8859-1 end to end, so there is no
// faithful transliteration.
func writeRawString(w io.Writer, s string) error {
	raw, err := latin1.Encode(s)
	if err != nil {
		return err
	}
	if err := binary.Write(w, binary.BigEndian, uint32(len(raw))); err != nil { //nolint:gosec // bounded by MaxMessageSize when framed
		return err
	}
	_, err = w.Write(raw)
	return err
}

func writeDouble(w io.Writer, f float64) error {
	if err := binary.Write(w, binary.BigEndian, typeDouble); err != nil {
		return err
	}
	mant, exp, err := encodeDouble(f)
	if err != nil {
		return err
	}
	if err := binary.Write(w, binary.BigEndian, mant); err != nil {
		return err
	}
	return binary.Write(w, binary.BigEndian, exp)
}

func writeStruct(w io.Writer, s value.Struct) error {
	if err := binary.Write(w, binary.BigEndian, typeStruct); err != nil {
		return err
	}
	if err := binary.Write(w, binary.BigEndian, uint32(len(s.Members))); err != nil { //nolint:gosec // bounded by MaxMessageSize when framed
		return err
	}
	for _, m := range s.Members {
		if err := writeRawString(w, m.Name); err != nil {
			return err
		}
		if m.Value == nil {
			return fmt.Errorf("binrpc: struct member %q is nil", m.Name)
		}
		if err := writeValue(w, m.Value); err != nil {
			return err
		}
	}
	return nil
}

func writeArray(w io.Writer, a value.Array) error {
	if err := binary.Write(w, binary.BigEndian, typeArray); err != nil {
		return err
	}
	if err := binary.Write(w, binary.BigEndian, uint32(len(a))); err != nil { //nolint:gosec // bounded by MaxMessageSize when framed
		return err
	}
	for i, v := range a {
		if v == nil {
			return fmt.Errorf("binrpc: array element %d is nil", i)
		}
		if err := writeValue(w, v); err != nil {
			return err
		}
	}
	return nil
}

// encodeDouble returns the (mantissa, exponent) pair BIN-RPC expects:
//
//	value = mantissa * 2^exponent / 2^30
//
// The formula is the firmware's own. OpenCCU-Base
// src/libXmlRpc/src/XmlRpcValue.cpp:670 encodes with
//
//	mantissa = int(frexp(value, &exponent) * double(1<<30))
//
// and :657 decodes with `ldexp(double(mantissa)/double(1<<30), exponent)`,
// so the exponent is frexp's (the one that normalises the mantissa into
// [0.5, 1)) and 2^30 is the scale.
//
// The truncation is the firmware's too, and it is not a floor. C's int()
// truncates toward zero, which differs from math.Floor on a negative value
// that does not land on a mantissa boundary: -0.1 encodes as -858993459
// there and as -858993460 under a floor, one unit in the last place
// (about 1.2e-10 on that value). Matching it keeps this encoder
// bit-identical to the firmware rather than merely close.
//
// Zero is encoded as (0, 0) rather than running the logarithm. NaN and Inf
// have no wire form and are refused.
func encodeDouble(val float64) (mantissa, exponent int32, err error) {
	if math.IsNaN(val) || math.IsInf(val, 0) {
		return 0, 0, fmt.Errorf("binrpc: %w: non-finite double %v", value.ErrUnrepresentable, val)
	}
	if val == 0 {
		return 0, 0, nil
	}
	exp := math.Floor(math.Log(math.Abs(val))/math.Ln2) + 1
	mant := math.Trunc((val * math.Pow(2, -exp)) * mantissaScale)
	// A finite float64 has |exp| <= 1075 and |mant| < 2^31, so both fit
	// int32; the conversions cannot wrap.
	return int32(mant), int32(exp), nil //nolint:gosec // range shown above
}
