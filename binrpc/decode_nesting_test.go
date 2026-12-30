// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package binrpc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"runtime"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// overclaimingFrame is a request of size payload bytes whose one parameter
// nests depth containers, each declaring as many elements as the bytes
// behind its own header could hold.
func overclaimingFrame(size, depth int, tag uint32) []byte {
	b := lyingRequestHeader(uint32(size))   //nolint:gosec // a small test size
	b = binary.BigEndian.AppendUint32(b, 0) // empty method name
	b = binary.BigEndian.AppendUint32(b, 1) // one parameter
	perElement := minValueWireBytes
	if tag == typeStruct {
		perElement = minMemberWireBytes
	}
	for range depth {
		b = binary.BigEndian.AppendUint32(b, tag)
		left := headerSize + size - len(b) - 4
		b = binary.BigEndian.AppendUint32(b, uint32(left/perElement)) //nolint:gosec // a small test size
		if tag == typeStruct {
			b = binary.BigEndian.AppendUint32(b, 0) // empty member name
		}
	}
	return append(b, make([]byte, headerSize+size-len(b))...)
}

// TestDecodeAllocationDoesNotGrowWithNesting decodes frames of one size
// whose containers all declare the most elements their bytes allow. What the
// decoder allocates must follow the size of the message, not the number of
// containers open at once.
func TestDecodeAllocationDoesNotGrowWithNesting(t *testing.T) {
	const size = 256 * 1024
	for _, tc := range []struct {
		name string
		tag  uint32
	}{{"arrays", typeArray}, {"structs", typeStruct}} {
		t.Run(tc.name, func(t *testing.T) {
			factor := func(depth int) float64 {
				frame := overclaimingFrame(size, depth, tc.tag)
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				_, err := ReadRequest(bytes.NewReader(frame))
				runtime.ReadMemStats(&after)
				if !errors.Is(err, hmrpc.ErrMalformed) {
					t.Fatalf("depth %d: err = %v, want ErrMalformed", depth, err)
				}
				return float64(after.TotalAlloc-before.TotalAlloc) / size
			}
			flat, deep := factor(1), factor(60)
			t.Logf("allocated per payload byte: depth 1: %.1f, depth 60: %.1f", flat, deep)
			if deep > flat+1 {
				t.Errorf("allocated %.1f times the payload at depth 60, %.1f times at depth 1", deep, flat)
			}
		})
	}
}

// TestDecodeAcceptsContainersWithSmallestElements nests containers whose
// elements are as short as the wire allows and whose siblings follow the
// nested one, so that a bound on declared counts that is too tight fails.
func TestDecodeAcceptsContainersWithSmallestElements(t *testing.T) {
	leaf := func() value.Value { return value.Bool(true) }
	var v value.Value = value.Array{leaf(), leaf()}
	for range 20 {
		v = value.Array{
			value.Struct{Members: []value.Member{{Name: "", Value: v}, {Name: "", Value: leaf()}}},
			value.Array{},
			leaf(),
			value.Struct{},
		}
	}
	var buf bytes.Buffer
	if err := WriteRequest(&buf, "m", []value.Value{v, leaf(), leaf()}); err != nil {
		t.Fatal(err)
	}
	want := bytes.Clone(buf.Bytes())
	req, err := ReadRequest(&buf)
	if err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	if err := WriteRequest(&buf, "m", req.Params); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf.Bytes(), want) {
		t.Error("the decoded request does not encode to the same bytes")
	}
}
