// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpc

import (
	"errors"
	"fmt"
	"strings"

	"sukramj.dev/go-hmrpc/internal/clip"
)

// FaultCode is the code of an XML-RPC or BIN-RPC fault. The CCU's interface
// processes use the codes of eQ-3's published HomeMatic XML-RPC fault
// catalogue; the two process families word their fault strings differently,
// and a code outside the catalogue occurs: VirtualDevices answers -321 to a
// getParamset for an unknown paramset (hmrpctest golden
// fault_unknown_paramset).
type FaultCode int

// The catalogue's fault codes. docs/errors.md lists each with the strings
// the interface processes send.
const (
	// FaultGeneral (-1) is the catch-all: an interface process falls back to
	// it when nothing more specific applies. A device that did not answer
	// produces it, and so do permanent conditions (an unknown method, a
	// getValue on a parameter that is not readable), so the code alone does
	// not tell a transient failure from a permanent one.
	FaultGeneral FaultCode = -1

	// FaultUnknownDevice (-2): the address names a device or channel the
	// interface process does not know. BidCos-RF words it "Unknown
	// instance", HmIP-RF "Invalid device".
	FaultUnknownDevice FaultCode = -2

	// FaultUnknownParamset (-3): the paramset name is not one the object
	// carries ("Unknown paramset", "Unknown Paramset: <name>").
	FaultUnknownParamset FaultCode = -3

	// FaultAddressExpected (-4): the call takes a device address and got a
	// channel's (OpenCCU-Base src/rfd/RFManager.cpp:908).
	FaultAddressExpected FaultCode = -4

	// FaultInvalidParameter (-5): unknown parameter or value ("Unknown
	// parameter", "Unknown Parameter for value key: <name>").
	FaultInvalidParameter FaultCode = -5

	// FaultOperationUnsupported (-6): the parameter does not support the
	// requested operation.
	FaultOperationUnsupported FaultCode = -6

	// FaultUpdateNotPossible (-7): the interface cannot carry out a firmware
	// update in its current state. BidCos-RF also answers it to an addDevice
	// whose pairing failed (OpenCCU-Base src/rfd/RFManager.cpp:1010-1011).
	FaultUpdateNotPossible FaultCode = -7

	// FaultDutyCycle (-8): too little duty cycle is left for the operation.
	// BidCos-RF raises it when a firmware update would exceed the airtime
	// budget (OpenCCU-Base src/rfd/RFDevice.cpp:1492, "not enough DutyCycle
	// free"); no setValue or putParamset path of rfd or hs485d emits it.
	FaultDutyCycle FaultCode = -8

	// FaultDeviceOutOfRange (-9): a temporary radio problem, per the
	// catalogue. BidCos-RF raises it when a device leaves the first frame of
	// a firmware update unanswered (OpenCCU-Base src/rfd/RFDevice.cpp:1547).
	FaultDeviceOutOfRange FaultCode = -9

	// FaultTransmissionPending (-10): a transmission is pending, per the
	// catalogue. What HmIP-RF does with the command meanwhile is not
	// witnessed here; rfd and hs485d never raise the code.
	FaultTransmissionPending FaultCode = -10
)

// Transient reports whether the catalogue describes the condition as one
// that can pass without the request changing: a general failure, an
// exhausted duty cycle, a device out of range, a transmission pending.
// Every other code names something missing or refused. Unknown codes are
// not transient.
//
// This is the protocol's classification, not a retry policy: whether to
// repeat a call also depends on the method ([MethodInfo.ResendSafe]) and on
// the fault message, which a consumer may weigh.
func (c FaultCode) Transient() bool {
	switch c {
	case FaultGeneral, FaultDutyCycle, FaultDeviceOutOfRange, FaultTransmissionPending:
		return true
	default:
		return false
	}
}

// Fault is an XML-RPC or BIN-RPC fault: the remote answered with an error.
// It matches [ErrClientException].
type Fault struct {
	Code    FaultCode
	Message string
}

// Error implements error. It shortens a Message above 512 bytes.
func (f *Fault) Error() string {
	return fmt.Sprintf("fault %d: %s", int(f.Code), clip.Message(f.Message))
}

// Transient reports whether the condition behind f can pass without the
// request changing: its code is transient ([FaultCode.Transient]) and its
// message does not name a permanent condition the code hides.
//
// The message recognised is that of an unknown method, sent under
// [FaultGeneral]: BidCos-RF answers
// "<method>: unknown method name" and CUxD "<method>: unknown.method name"
// (hmrpctest golden fault_unknown_method on BidCoS-RF, system.multicall on
// CUxD). Repeating such a call cannot succeed. Every other -1 counts
// as transient, since a device that did not answer is reported the same
// way; that includes permanent ones such as rfd's getValue on a parameter
// that is not readable (OpenCCU-Base src/rfd/RFChannel.cpp:142-145).
func (f *Fault) Transient() bool {
	if f == nil || !f.Code.Transient() {
		return false
	}
	return !unknownMethodMessage(f.Message)
}

// unknownMethodMessage reports whether msg is an interface process's
// "unknown method" fault string.
func unknownMethodMessage(msg string) bool {
	return strings.HasSuffix(msg, ": unknown method name") ||
		strings.HasSuffix(msg, ": unknown.method name")
}

// Is reports that every fault is a client exception.
func (f *Fault) Is(target error) bool {
	return target == ErrClientException
}

// FaultFrom returns the fault a server answers with for err: a [*Fault] in
// the chain of err passes through unchanged, anything else becomes
// [FaultGeneral] with the error's text.
func FaultFrom(err error) *Fault {
	if f, ok := errors.AsType[*Fault](err); ok {
		return f
	}
	return &Fault{Code: FaultGeneral, Message: err.Error()}
}
