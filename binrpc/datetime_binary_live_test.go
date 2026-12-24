// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package binrpc

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/value"
)

// testdata/datetime-binary holds exchanges with rfd (reached on port 32001
// through an SSH tunnel, since the port is closed to the LAN) and with CUxD on 8701. rfd's
// volatile metadata store keeps any value in memory and returns it, so a
// set and a get show how rfd decodes and encodes each type.

func liveFrame(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "datetime-binary", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Every captured request is the bytes this encoder writes for it.
func TestLiveDateTimeAndBinaryRequestsAreThisEncodersBytes(t *testing.T) {
	t.Parallel()
	when := value.DateTime(time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC))
	blob := value.Base64{0x00, 0x01, 0x7F, 0x80, 0xFF}
	for name, call := range map[string][]value.Value{
		"rfd_set_datetime":       {value.String("setVolatileMetadata"), value.String("hmrpc-probe-dt"), when},
		"rfd_set_binary":         {value.String("setVolatileMetadata"), value.String("hmrpc-probe-bin"), blob},
		"rfd_set_binary_empty":   {value.String("setVolatileMetadata"), value.String("hmrpc-probe-bin0"), value.Base64{}},
		"cuxd_getvalue_datetime": {value.String("getValue"), value.String("CUX4000001:1"), when},
		"cuxd_getvalue_binary":   {value.String("getValue"), value.String("CUX4000001:1"), blob},
	} {
		var buf bytes.Buffer
		if err := WriteRequest(&buf, string(call[0].(value.String)), call[1:]); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if want := liveFrame(t, name+".request"); !bytes.Equal(buf.Bytes(), want) {
			t.Errorf("%s: % X\nwant % X", name, buf.Bytes(), want)
		}
	}
}

// rfd accepted both types and sent them back: the binary value unchanged,
// and every answer re-encodes to rfd's own bytes.
func TestLiveRFDReturnsDateTimeAndBinary(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"rfd_set_datetime", "rfd_set_binary", "rfd_set_binary_empty"} {
		resp, err := ReadResponse(bytes.NewReader(liveFrame(t, name+".response")))
		if err != nil || resp.Fault != nil {
			t.Errorf("%s: rfd refused the value: %v %v", name, err, resp)
		}
	}
	for name, want := range map[string][]byte{
		"rfd_get_binary":       {0x00, 0x01, 0x7F, 0x80, 0xFF},
		"rfd_get_binary_empty": {},
	} {
		raw := liveFrame(t, name+".response")
		resp, err := ReadResponse(bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if b, ok := resp.Value.(value.Base64); !ok || !bytes.Equal(b, want) {
			t.Errorf("%s = %#v, want % X", name, resp.Value, want)
		}
		var buf bytes.Buffer
		if err := WriteResponse(&buf, resp.Value); err != nil || !bytes.Equal(buf.Bytes(), raw) {
			t.Errorf("%s: re-encoded % X, rfd sent % X (%v)", name, buf.Bytes(), raw, err)
		}
	}
}

// rfd reads a date-time as UTC seconds but writes its stored value back
// as local time (OpenCCU-Base src/libXmlRpc/src/XmlRpcValue.cpp:877-903),
// so a value it stores comes back moved by the CCU's UTC offset: sent as
// 12:00 UTC to a CCU on Europe/Berlin in December, returned as 11:00 UTC.
func TestLiveRFDMovesADateTimeByItsUTCOffset(t *testing.T) {
	t.Parallel()
	raw := liveFrame(t, "rfd_get_datetime.response")
	resp, err := ReadResponse(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	dt, ok := resp.Value.(value.DateTime)
	if want := time.Date(2026, 12, 3, 11, 0, 0, 0, time.UTC); !ok || !dt.Time().Equal(want) {
		t.Fatalf("rfd returned %#v, want %v", resp.Value, want)
	}
	var buf bytes.Buffer
	if err := WriteResponse(&buf, dt); err != nil || !bytes.Equal(buf.Bytes(), raw) {
		t.Errorf("re-encoded % X, rfd sent % X (%v)", buf.Bytes(), raw, err)
	}
}

// The negative control: a tag that does not exist makes rfd fail the call
// as a whole, unlike tags 0x005 and 0x006. CUxD answers a date-time, a
// binary value, an int and the non-existent tag with the same fault, so
// its answers cannot tell whether it decodes 0x005 and 0x006.
func TestLiveUnknownTagIsNotLikeDateTimeOrBinary(t *testing.T) {
	t.Parallel()
	fault := func(name string) string {
		resp, err := ReadResponse(bytes.NewReader(liveFrame(t, name+".response")))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if resp.Fault == nil {
			return "no fault"
		}
		return resp.Fault.Message
	}
	if got := fault("rfd_unknown_tag"); got != ": unknown method name" {
		t.Errorf("rfd, unknown tag: %q", got)
	}
	if got := fault("rfd_after_unknown"); got != "no fault" {
		t.Errorf("rfd after the unknown tag: %q", got)
	}
	base := fault("cuxd_methodhelp_int")
	for _, n := range []string{"cuxd_methodhelp_datetime", "cuxd_methodhelp_binary", "cuxd_unknown_tag"} {
		if got := fault(n); got != base {
			t.Errorf("%s: %q, want CUxD's answer for an int, %q", n, got, base)
		}
	}
}
