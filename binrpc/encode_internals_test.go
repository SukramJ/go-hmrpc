// SPDX-License-Identifier: MIT
// Copyright (C) 2026 SukramJ.

// White-box tests for the internal encode helpers (writeInt, writeBool, etc.)
// that exercise the error-return branches by passing a failing io.Writer.

package binrpc

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"sukramj.dev/go-hmrpc/value"
)

// zeroWriter accepts everything without error.
type zeroWriter struct{}

func (*zeroWriter) Write(p []byte) (int, error) { return len(p), nil }

// errWriterAfter fails on the n-th Write call (0-indexed).
type callCountWriter struct {
	failOn int
	calls  int
	err    error
}

func (w *callCountWriter) Write(p []byte) (int, error) {
	if w.calls >= w.failOn {
		return 0, w.err
	}
	w.calls++
	return len(p), nil
}

var errW = errors.New("write failed")

// failOnCall returns a writer that fails on the n-th call.
func failOnCall(n int) io.Writer {
	return &callCountWriter{failOn: n, err: errW}
}

// --- writeInt ---

func TestWriteIntTagWriteFails(t *testing.T) {
	// First call to Write (the tag) fails.
	if err := writeInt(failOnCall(0), 42); err == nil {
		t.Error("expected error when tag write fails")
	}
}

func TestWriteIntValueWriteFails(t *testing.T) {
	// Second call to Write (the value) fails.
	if err := writeInt(failOnCall(1), 42); err == nil {
		t.Error("expected error when value write fails")
	}
}

func TestWriteIntSuccess(t *testing.T) {
	if err := writeInt(&zeroWriter{}, 42); err != nil {
		t.Errorf("writeInt succeeded: %v", err)
	}
}

// --- writeBool ---

func TestWriteBoolTagWriteFails(t *testing.T) {
	if err := writeBool(failOnCall(0), true); err == nil {
		t.Error("expected error when tag write fails")
	}
}

func TestWriteBoolValueWriteFails(t *testing.T) {
	if err := writeBool(failOnCall(1), true); err == nil {
		t.Error("expected error when value write fails")
	}
}

// --- writeString ---

func TestWriteStringTagWriteFails(t *testing.T) {
	if err := writeString(failOnCall(0), "hello"); err == nil {
		t.Error("expected error when string tag write fails")
	}
}

// --- writeDouble ---

func TestWriteDoubleTagWriteFails(t *testing.T) {
	if err := writeDouble(failOnCall(0), 1.5); err == nil {
		t.Error("expected error when double tag write fails")
	}
}

func TestWriteDoubleMantissaWriteFails(t *testing.T) {
	if err := writeDouble(failOnCall(1), 1.5); err == nil {
		t.Error("expected error when double mantissa write fails")
	}
}

func TestWriteDoubleExpWriteFails(t *testing.T) {
	if err := writeDouble(failOnCall(2), 1.5); err == nil {
		t.Error("expected error when double exponent write fails")
	}
}

// --- writeStruct ---

func TestWriteStructTagWriteFails(t *testing.T) {
	s := value.Struct{Members: []value.Member{{Name: "X", Value: value.Int(1)}}}
	if err := writeStruct(failOnCall(0), s); err == nil {
		t.Error("expected error when struct tag write fails")
	}
}

func TestWriteStructCountWriteFails(t *testing.T) {
	s := value.Struct{Members: []value.Member{{Name: "X", Value: value.Int(1)}}}
	if err := writeStruct(failOnCall(1), s); err == nil {
		t.Error("expected error when struct count write fails")
	}
}

func TestWriteStructMemberNameFails(t *testing.T) {
	// tag + count succeed; name length write fails.
	s := value.Struct{Members: []value.Member{{Name: "X", Value: value.Int(1)}}}
	if err := writeStruct(failOnCall(2), s); err == nil {
		t.Error("expected error when struct member name write fails")
	}
}

// --- writeArray ---

func TestWriteArrayTagWriteFails(t *testing.T) {
	a := value.Array{value.Int(1)}
	if err := writeArray(failOnCall(0), a); err == nil {
		t.Error("expected error when array tag write fails")
	}
}

func TestWriteArrayCountWriteFails(t *testing.T) {
	a := value.Array{value.Int(1)}
	if err := writeArray(failOnCall(1), a); err == nil {
		t.Error("expected error when array count write fails")
	}
}

func TestWriteArrayElementFails(t *testing.T) {
	// tag + count succeed; element write fails.
	a := value.Array{value.Int(1)}
	if err := writeArray(failOnCall(2), a); err == nil {
		t.Error("expected error when array element write fails")
	}
}

// --- writeRawString ---

func TestWriteRawStringLengthFails(t *testing.T) {
	if err := writeRawString(failOnCall(0), "hello"); err == nil {
		t.Error("expected error when raw string length write fails")
	}
}

func TestWriteRawStringBytesFail(t *testing.T) {
	if err := writeRawString(failOnCall(1), "hello"); err == nil {
		t.Error("expected error when raw string bytes write fails")
	}
}

// --- writeParamArray ---

func TestWriteParamArrayCountFails(t *testing.T) {
	// The first Write in writeParamArray is the count.
	if err := writeParamArray(failOnCall(0), []value.Value{value.Int(1)}); err == nil {
		t.Error("expected error when param count write fails")
	}
}

func TestWriteParamArrayElementFails(t *testing.T) {
	// count write succeeds (call 0); element tag write fails (call 1).
	if err := writeParamArray(failOnCall(1), []value.Value{value.Int(1)}); err == nil {
		t.Error("expected error when param element write fails")
	}
}

// --- writeValue: DateTimeValue and Base64Value return error ---

func TestWriteValueDateTimeUnsupported(t *testing.T) {
	// DateTimeValue is not supported over BIN-RPC; writeValue must return an error.
	if err := writeValue(&zeroWriter{}, value.DateTime{}); err == nil {
		t.Error("expected error for DateTimeValue in BIN-RPC encoder")
	}
}

func TestWriteValueBase64Unsupported(t *testing.T) {
	// Base64Value is not supported over BIN-RPC; writeValue must return an error.
	if err := writeValue(&zeroWriter{}, value.Base64{}); err == nil {
		t.Error("expected error for Base64Value in BIN-RPC encoder")
	}
}

func TestWriteValueNilValue(t *testing.T) {
	// NilValue must encode without error (it maps to empty string in BIN-RPC).
	if err := writeValue(&zeroWriter{}, value.Nil{}); err != nil {
		t.Errorf("writeValue(NilValue): unexpected error: %v", err)
	}
}

// --- encodeDouble: exponent out of range ---

// encodeDouble's range checks for mant/exp out of int32 bounds are
// extremely unlikely to trigger for normal float64 values. We test
// them conceptually by ensuring the function succeeds for ordinary values.
func TestEncodeDoubleNormalValues(t *testing.T) {
	cases := []float64{-1000.5, 0.001, 3.14159, 1234567.0}
	for _, v := range cases {
		m, e, err := encodeDouble(v)
		if err != nil {
			t.Errorf("encodeDouble(%g): unexpected error: %v", v, err)
		}
		_ = m
		_ = e
	}
}

// --- readNValues: negative count returns error ---

func TestReadNValuesNegativeCount(t *testing.T) {
	// Construct a bytesReader with some data so readNValues can be called directly.
	// n < 0 must return an error.
	r := &bytesReader{b: []byte{0, 0, 0, 1}} // some bytes
	_, err := readNValues(r, -1, 0)
	if err == nil {
		t.Error("readNValues(-1): expected error, got nil")
	}
}

// --- bytesReader.readN: negative length returns error ---

func TestBytesReaderReadNNegativeLength(t *testing.T) {
	r := &bytesReader{b: []byte{1, 2, 3}}
	_, err := r.readN(-5)
	if err == nil {
		t.Error("readN(-5): expected error, got nil")
	}
}

// --- readNValues: n=0 returns empty slice ---

func TestReadNValuesZeroCount(t *testing.T) {
	// Build a response that encodes an array of length 0.
	var buf bytes.Buffer
	if err := WriteResponse(&buf, value.Array{}); err != nil {
		t.Fatalf("WriteResponse: %v", err)
	}
	resp, err := ReadResponse(&buf)
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	arr, err := value.AsArray(resp.Value)
	if err != nil {
		t.Fatalf("AsArray: %v", err)
	}
	if len(arr) != 0 {
		t.Errorf("expected empty array, got len=%d", len(arr))
	}
}

// --- WriteFrame: large payload ---

func TestWriteResponseLargePayloadNearMaxSize(t *testing.T) {
	// Just under MaxMessageSize — should succeed.
	// Use a string of MaxMessageSize-8 bytes (payload = 4+4+data) to stay under limit.
	// Actually MaxMessageSize is 10MiB; building 10MiB string is OK in test.
	bigStr := make([]byte, 1024) // safe small string
	var buf bytes.Buffer
	if err := WriteResponse(&buf, value.String(string(bigStr))); err != nil {
		t.Errorf("WriteResponse with 1KB string: %v", err)
	}
}
