// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package binrpc

// Wire-format constants; see the package documentation for the layout.
const (
	// Message types, the fourth header byte.
	msgTypeRequest  uint8 = 0x00
	msgTypeResponse uint8 = 0x01
	msgTypeFault    uint8 = 0xFF

	// Value type tags, written as u32 big-endian.
	typeInt    uint32 = 0x01
	typeBool   uint32 = 0x02
	typeString uint32 = 0x03
	typeDouble uint32 = 0x04
	// typeDateTime carries a u32 count of seconds since the Unix epoch;
	// typeBinary a u32 length and the raw bytes (OpenCCU-Base
	// src/libXmlRpc/src/XmlRpcValue.cpp:88-89 for the tags).
	typeDateTime uint32 = 0x05
	typeBinary   uint32 = 0x06
	typeArray    uint32 = 0x100
	typeStruct   uint32 = 0x101

	// mantissaScale is the denominator in BIN-RPC's double representation:
	// value = mantissa * 2^exp / 2^30.
	mantissaScale float64 = 1 << 30

	// headerSize is the length of the frame header: marker, type, size.
	headerSize = 8
)

// MaxMessageSize bounds the payload of a BIN-RPC message, in bytes. The
// decoders refuse a frame whose header declares more, and the encoders
// refuse to write one. [WithResponseLimit] and [WithRequestLimit] set a
// different read bound for a client or a server.
const MaxMessageSize int64 = 10 * 1024 * 1024

// MaxDecodeDepth bounds how deeply arrays and structs may nest in a decoded
// value. Without the bound a crafted message drives the recursive decoder
// into a stack overflow, which kills the process instead of failing the
// call: about 1.3 million nested arrays fit under [MaxMessageSize]. Real
// interface-process answers and paramsets nest a few levels (a struct of
// values, an array of structs); 64 is far above any of them.
const MaxDecodeDepth = 64

const (
	// initialPayloadCap is the buffer capacity readFrame reserves up front
	// for a frame payload. The buffer then grows with the bytes that
	// actually arrive, so a header declaring a large size but sending no
	// body costs at most this much per connection rather than the full
	// declared size. 64 KiB comfortably holds a real callback frame without
	// an early re-grow.
	initialPayloadCap int64 = 64 * 1024

	// minValueWireBytes and minMemberWireBytes are the smallest number of
	// wire bytes an array element / struct member is guaranteed to consume:
	// every value starts with a 4-byte type tag, and every struct member
	// additionally starts with a 4-byte name-length field. A declared count
	// claims min bytes per element of what is left of the payload
	// (bytesReader.claim), so a crafted count can neither truncate past the
	// guard on 32-bit builds and panic make(), nor drive make() to
	// pre-allocate slices far larger than the payload can ever fill (on a
	// 64-bit build a value.Value slot is 16 bytes and a value.Member slot 32,
	// so the slices of all open containers together stay within four times
	// the payload). The bound never rejects a legitimate message: a payload
	// holding N elements always carries at least min*N bytes.
	minValueWireBytes  = 4
	minMemberWireBytes = 8
)

// marker is the fixed 3-byte preamble of every BIN-RPC message.
const marker = "Bin"
