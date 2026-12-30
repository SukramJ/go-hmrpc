# Errors

The error of a call a go-hmrpc client sent wraps one of the sentinels of
the root package and carries a `*hmrpc.ContextError` with the
call's protocol, method, host and interface. Match with `errors.Is` /
`errors.As`; read the call with `hmrpc.ErrorContext`.

## Sentinels

| Sentinel | Meaning | Typical source |
| --- | --- | --- |
| `ErrAuthFailure` | credentials rejected or session expired | HTTP 401; JSON-RPC session invalid |
| `ErrPermissionDenied` | authenticated, privilege level too low | JSON-RPC error code 400 |
| `ErrScopeMissing` | the token lacks the scope the operation needs; matched by every `*ScopeMissingError` (`Scope`, `Operation`), which also matches `ErrPermissionDenied` | openccu-lite: HTTP 403 naming a scope, a proxy tier refusal ([occulited.md](./occulited.md)) |
| `ErrNoConnection` | the remote could not be reached, or the connection broke | DNS, TCP, TLS errors; resets |
| `ErrReplyLost` | the request was written, the reply never arrived; wraps `ErrNoConnection` | timeout or reset after the write |
| `ErrClientException` | the remote answered with an error | every `*hmrpc.Fault`; unexpected HTTP status |
| `ErrMalformed` | the answer violates the protocol; wraps `ErrClientException` | unparsable XML, bad BIN-RPC header |
| `ErrInternalBackendException` | the remote reported an internal failure | HTTP 5xx; JSON-RPC -32603 |
| `ErrUnsupported` | the method is not offered, or cannot be carried | `system.listMethods` lacks it |
| `ErrUnencodableString` | a string contains a character outside ISO-8859-1 | XML-RPC / BIN-RPC encoders; `rega` scripts; `jsonrpc.Substitute` |
| `rega.ErrSyntax` | ReGa did not parse the script | completion marker absent ([rega.md](./rega.md)) |
| `rega.ErrAborted` | the script stopped before its end | completion marker `false` |

`ErrReplyLost` deserves care: whether the remote executed the call is
unknown. Repeat only a method the catalogue marks as safe to repeat.

## XML-RPC and BIN-RPC fault codes

The CCU's interface processes answer with the codes of eQ-3's published
HomeMatic XML-RPC fault catalogue. They arrive as `*hmrpc.Fault`.

| Code | Constant | Meaning | Transient |
| ---: | --- | --- | --- |
| -1 | `FaultGeneral` | catch-all; also used for many permanent conditions | yes |
| -2 | `FaultUnknownDevice` | unknown device or channel address ("Unknown instance" from BidCos-RF, "Invalid device" from HmIP-RF) | no |
| -3 | `FaultUnknownParamset` | the object does not carry that paramset | no |
| -4 | `FaultAddressExpected` | a device address was required and a channel's was given | no |
| -5 | `FaultInvalidParameter` | unknown parameter or value | no |
| -6 | `FaultOperationUnsupported` | the parameter does not support the operation | no |
| -7 | `FaultUpdateNotPossible` | no firmware update possible in the current state; BidCos-RF also answers it to an `addDevice` whose pairing failed (OpenCCU-Base `src/rfd/RFManager.cpp:1010-1011`) | no |
| -8 | `FaultDutyCycle` | not enough duty cycle left; BidCos-RF raises it on a firmware update (OpenCCU-Base `src/rfd/RFDevice.cpp:1492`) | yes |
| -9 | `FaultDeviceOutOfRange` | temporary radio problem, per the catalogue; BidCos-RF raises it when a device leaves the first frame of a firmware update unanswered (OpenCCU-Base `src/rfd/RFDevice.cpp:1547`) | yes |
| -10 | `FaultTransmissionPending` | a transmission is pending; what HmIP-RF does with the command meanwhile is not witnessed here | yes |

"Transient" is `FaultCode.Transient()`: the catalogue describes the
condition as one that can pass. It is not a retry policy. `-1` in
particular is also what an interface process sends for permanent
conditions, so a consumer weighs the message and the method before it
repeats a call.

`(*Fault).Transient()` weighs the message where the wire settles it: a
`-1` whose message is an interface process's "unknown method" string is
not transient. BidCos-RF sends `<method>: unknown method name`, CUxD
`<method>: unknown.method name` (golden corpus: `fault_unknown_method` on
BidCoS-RF, `system.multicall` on CUxD). Every other `-1` counts as transient,
a permanent one included, because a device that did not answer is reported
the same way. An
unknown paramset is not a `-1` on a CCU: BidCos-RF answers `-3`, HmIP-RF
an empty struct, VirtualDevices `-321`, a code outside the catalogue
(golden `fault_unknown_paramset`).

A server built with go-hmrpc answers a handler error with
`hmrpc.FaultFrom(err)`: a `*hmrpc.Fault` passes through, anything else
becomes code -1 with the error's text.
