// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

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

// The expected bytes follow the firmware's libXmlRpc: tag 0x005 and the
// seconds since the epoch as a big-endian u32 (timeToStream), tag 0x006, a
// big-endian u32 length and the raw bytes (binaryToStream); OpenCCU-Base
// src/libXmlRpc/src/XmlRpcValue.cpp:88-89, :895-903, :998-1010.
func TestDateTimeAndBinaryEncodeAsTheFirmwareWritesThem(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		v    value.Value
		want []byte
	}{
		{"datetime", value.DateTime(time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)), []byte{0, 0, 0, 5, 0x6B, 0x11, 0x59, 0xC0}},
		{"datetime epoch", value.DateTime(time.Unix(0, 0)), []byte{0, 0, 0, 5, 0, 0, 0, 0}},
		{"datetime last u32 second", value.DateTime(time.Unix(math.MaxUint32, 0)), []byte{0, 0, 0, 5, 0xFF, 0xFF, 0xFF, 0xFF}},
		{"datetime drops the fraction", value.DateTime(time.Unix(1, 999_999_999)), []byte{0, 0, 0, 5, 0, 0, 0, 1}},
		{"datetime in another zone", value.DateTime(time.Unix(60, 0).In(time.FixedZone("x", 3600))), []byte{0, 0, 0, 5, 0, 0, 0, 60}},
		{"binary", value.Base64{0x00, 0x01, 0xFF}, []byte{0, 0, 0, 6, 0, 0, 0, 3, 0x00, 0x01, 0xFF}},
		{"binary empty", value.Base64{}, []byte{0, 0, 0, 6, 0, 0, 0, 0}},
	}
	for _, c := range cases {
		var buf bytes.Buffer
		if err := writeValue(&buf, c.v); err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if !bytes.Equal(buf.Bytes(), c.want) {
			t.Errorf("%s: % X, want % X", c.name, buf.Bytes(), c.want)
		}
	}
}

func TestDateTimeAndBinaryRoundTrip(t *testing.T) {
	t.Parallel()
	when := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	in := value.Array{
		value.DateTime(when),
		value.Base64{0xDE, 0xAD, 0xBE, 0xEF},
		value.Struct{Members: []value.Member{{Name: "blob", Value: value.Base64{}}, {Name: "at", Value: value.DateTime(when)}}},
	}
	var buf bytes.Buffer
	if err := WriteRequest(&buf, "m", []value.Value{in}); err != nil {
		t.Fatal(err)
	}
	req, err := ReadRequest(&buf)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := req.Params[0].(value.Array)
	if !ok || len(got) != 3 {
		t.Fatalf("params = %#v", req.Params)
	}
	if dt, ok := got[0].(value.DateTime); !ok || !dt.Time().Equal(when) || dt.Time().Location() != time.UTC {
		t.Errorf("datetime = %#v, want %v in UTC", got[0], when)
	}
	if b, ok := got[1].(value.Base64); !ok || !bytes.Equal(b, []byte{0xDE, 0xAD, 0xBE, 0xEF}) {
		t.Errorf("binary = %#v", got[1])
	}
	s, ok := got[2].(value.Struct)
	if !ok || len(s.Members) != 2 {
		t.Fatalf("struct = %#v", got[2])
	}
	if b, ok := s.Members[0].Value.(value.Base64); !ok || len(b) != 0 {
		t.Errorf("empty binary = %#v", s.Members[0].Value)
	}
}

// A decoded binary value must not alias the frame buffer, which a reader
// may reuse.
func TestDecodedBinaryOwnsItsBytes(t *testing.T) {
	t.Parallel()
	raw := []byte{0, 0, 0, 6, 0, 0, 0, 2, 0xAA, 0xBB}
	v, err := readValue(&bytesReader{b: raw}, 0)
	if err != nil {
		t.Fatal(err)
	}
	raw[8] = 0
	if b := v.(value.Base64); b[0] != 0xAA {
		t.Fatalf("decoded binary changed with the frame buffer: % X", b)
	}
}

func TestTruncatedDateTimeAndBinaryAreMalformed(t *testing.T) {
	t.Parallel()
	for name, raw := range map[string][]byte{
		"datetime short":        {0, 0, 0, 5, 0, 0, 1},
		"binary no length":      {0, 0, 0, 6, 0, 0},
		"binary length too big": {0, 0, 0, 6, 0, 0, 0, 4, 1, 2, 3},
		"binary length huge":    {0, 0, 0, 6, 0xFF, 0xFF, 0xFF, 0xFF, 1},
	} {
		if _, err := readValue(&bytesReader{b: raw}, 0); !errors.Is(err, hmrpc.ErrMalformed) {
			t.Errorf("%s: err = %v, want ErrMalformed", name, err)
		}
	}
}
