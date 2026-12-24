// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package binrpc implements BIN-RPC: the codec, a client and a server.
//
// BIN-RPC carries the same calls as XML-RPC (method name, parameter list,
// one result or a fault) in a compact binary envelope over raw TCP. CUxD
// speaks it, and a CCU interface process accepts it for callbacks
// registered with an xmlrpc_bin:// URL.
//
// # Wire format
//
// Everything is big-endian. Every message starts with an 8-byte header:
//
//	'B' 'i' 'n' <type:u8> <payloadSize:u32>
//
// followed by payloadSize bytes. The type byte is 0x00 for a request, 0x01
// for a response and 0xFF for a fault (OpenCCU-Base
// src/libXmlRpc/src/XmlRpcServerConnection.cpp:35 for the signature,
// src/libXmlRpc/src/XmlRpcClient.cpp:477-479 for the fault byte and the
// length). A request payload is the method name as a length-prefixed string
// without a type tag, then a u32 parameter count and the parameters. A
// response payload is one value; a fault payload is a struct with the
// members faultCode (int) and faultString (string).
//
// A value is a u32 type tag followed by its body (OpenCCU-Base
// src/libXmlRpc/src/XmlRpcValue.cpp:84-91 for the tags):
//
//	0x001 int     i32
//	0x002 bool    u8, non-zero is true
//	0x003 string  u32 length, ISO-8859-1 bytes
//	0x004 double  i32 mantissa, i32 exponent: mantissa * 2^exponent / 2^30
//	0x005 date    u32 seconds since the Unix epoch
//	0x006 binary  u32 length, raw bytes
//	0x100 array   u32 count, count values
//	0x101 struct  u32 count, count times (u32 name length, name, value)
//
// # Value kinds
//
// This package encodes and decodes every value kind: [value.Int],
// [value.Bool], [value.String], [value.Double], [value.DateTime],
// [value.Base64], [value.Array] and [value.Struct]. BIN-RPC has no nil tag:
// [value.Nil] (and a nil result) is sent as an empty string, so it decodes
// as an empty [value.String]. Non-finite doubles have no wire form and are
// refused in both directions.
//
// A [value.DateTime] travels as whole seconds since the Unix epoch, the
// form of the firmware's libXmlRpc (OpenCCU-Base
// src/libXmlRpc/src/XmlRpcValue.cpp:877-903); it decodes in UTC, and a
// time before 1970 or after 2106-02-07 is refused with
// [hmrpc.ErrUnsupported]. rfd reads such a value as UTC but writes a stored
// one back as local time, so a date-time it keeps comes back moved by the
// CCU's UTC offset. A [value.Base64] travels as raw bytes.
//
// Strings are ISO-8859-1 on the wire. A string with a character outside it
// is refused with [hmrpc.ErrUnencodableString] instead of being stored
// corrupted.
//
// # Errors
//
// A decoder error about the bytes themselves wraps [hmrpc.ErrMalformed]; an
// error from the underlying reader is returned wrapped, without it. The
// [Client] wraps every error in a [*hmrpc.ContextError]; see [Client.Call].
package binrpc
