# Interface-process client

Package `proc` is a typed client for the XML-RPC / BIN-RPC methods of the
CCU interface processes (BidCos-RF, BidCos-Wired, HmIP-RF, VirtualDevices,
CUxD). It sits on top of `hmrpc.Caller`, so the same code runs over
`xmlrpc.Client` and `binrpc.Client`:

```go
c, _ := xmlrpc.NewClient("http://ccu:2001/")
p := proc.New(c)
devices, err := p.ListDevices(ctx)
```

Every method takes `ctx context.Context` first, sends the arguments in the
order the open implementation reads them, and decodes the result into a
typed struct. Which processes serve a method is the method catalogue's
answer ([methods.md](./methods.md), `hmrpc.LookupMethod`); `proc` does not
refuse a call on a process that does not serve it.

## Values, structs and errors

- A value whose wire type is a variant stays `value.Value`: the result of
  `GetValue`, the argument of `SetValue`, metadata, and `Min` / `Max` /
  `Default` of a parameter description.
- A paramset stays `value.Struct`, which keeps the wire order.
- Every typed struct keeps the decoded original in `Raw` (`value.Struct`, or
  `value.Array` for a service message), so a member the package does not
  name, or one a later firmware adds, is never lost. A missing member stays
  zero.
- The Caller's error is returned unchanged: a fault arrives as the
  `*hmrpc.Fault` the transport returned. An answer whose shape matches
  neither the source nor a witnessed variant is an error wrapping
  `hmrpc.ErrMalformed`.
- Integer arguments are `int32` (or a named `int32` type): the wire carries
  32-bit integers only.

## Methods

Sources are `path:line` in OpenCCU-Base at the catalogue revision
(`hmrpc.CatalogRevision`); `rfd` is `src/rfd/XmlRpcMethods.cpp`, `hs485d`
is `src/hs485d/XmlRpcMethods.cpp`. Witnesses are files under
`hmrpctest/golden/`.

| Go method | Wire call | Result | Source | Golden witness |
| --- | --- | --- | --- | --- |
| `Init` | `init(url, interface_id)` | — | rfd :597, hs485d :501 | `xmlrpc/*/init_*`, `binrpc/CUxD/init_*` |
| `Deinit` | `init(url)` | — | rfd :590, :600 | `xmlrpc/*/deinit_*`, `binrpc/CUxD/deinit_*` |
| `Ping` | `ping(caller_id)` | — | rfd :1226, :1237, hs485d :634 | `*/ping_*` |
| `ListDevices` | `listDevices()` | `[]DeviceDescription` | rfd :67, hs485d :56 | `*/listDevices` |
| `ListTeams` | `listTeams()` | `[]DeviceDescription` | rfd :86 | — |
| `GetDeviceDescription` | `getDeviceDescription(address)` | `DeviceDescription` | rfd :106, hs485d :95 | `*/getDeviceDescription` |
| `DeleteDevice` | `deleteDevice(address, flags)` | — | rfd :122-125, :132, hs485d :206 | — |
| `AbortDeleteDevice` | `abortDeleteDevice(address)` | — | rfd :157 | — |
| `AddDevice`, `AddDeviceWithMode` | `addDevice(serial[, install_mode])` | `DeviceDescription` | rfd :753, :756-758 | — |
| `ListReplaceableDevices`, `…Level` | `listReplaceableDevices(new_address[, replace_level])` | `[]DeviceDescription` | rfd :1159, hs485d :610, :614 | — |
| `ReplaceDevice` | `replaceDevice(old, new)` | `bool` | rfd :1126, hs485d :579 | — |
| `UpdateFirmware` | `updateFirmware(address)` | `bool` | rfd :1112-1119, hs485d :519-525 | — |
| `RefreshDeployedDeviceFirmwareList` | `refreshDeployedDeviceFirmwareList()` | — | rfd :1210 | — |
| `ClearConfigCache` | `clearConfigCache(address)` | — | rfd :524, hs485d :430 | — |
| `RestoreConfigToDevice` | `restoreConfigToDevice(address)` | — | rfd :543, hs485d :448 | — |
| `AddVirtualDeviceInstance` | `addVirtualDeviceInstance(sysinfo)` | `bool` | rfd :1140-1152 | — |
| `SearchDevices` | `searchDevices()` | `int` | hs485d :65-81 | — |
| `GetParamsetDescription` | `getParamsetDescription(address, key)` | `ParamsetDescription` | rfd :180, hs485d :115 | `*/getParamsetDescription_*` |
| `GetParamsetID` | `getParamsetId(address, type)` | `string` | rfd :705, hs485d :135 | — |
| `GetParamset`, `GetParamsetMode` | `getParamset(address, key[, mode])` | `value.Struct` | rfd :238, :243-247, hs485d :182 | `*/getParamset_VALUES` |
| `PutParamset`, `PutParamsetRxMode` | `putParamset(address, key, set[, rx_mode])` | — | rfd :207, :211-215, hs485d :160 | — |
| `GetValue`, `GetValueMode` | `getValue(address, key[, mode])` | `value.Value` | rfd :297, :301-305, hs485d :232 | `xmlrpc/HmIP-RF/getValue`, `*/fault_unknown_device` |
| `SetValue`, `SetValueRxMode` | `setValue(address, key, value[, rx_mode])` | — | rfd :331, :335-339, hs485d :254 | `xmlrpc/HmIP-RF/write_setValue_*`, `binrpc/CUxD/setValue_*` |
| `DetermineParameter` | `determineParameter(address, key, parameter)` | — | rfd :273 | — |
| `ReportValueUsage` | `reportValueUsage(address, value_id, ref_counter)` | `bool` | rfd :716-727, :734, hs485d :547 | — |
| `GetLinks` | `getLinks(address, flags)` | `[]Link` | rfd :384-402, :409, hs485d :320 | `xmlrpc/*/getLinks` (empty) |
| `GetLinkPeers` | `getLinkPeers(address)` | `[]string` | rfd :362, hs485d :276 | — |
| `GetLinkInfo` | `getLinkInfo(sender, receiver)` | `LinkInfo` | rfd :480-486, hs485d :387-393 | — |
| `SetLinkInfo` | `setLinkInfo(sender, receiver, name, description)` | — | rfd :458, hs485d :367 | — |
| `AddLink`, `AddLinkWithInfo` | `addLink(sender, receiver[, name, description])` | — | rfd :431, :438-443, hs485d :341 | — |
| `RemoveLink` | `removeLink(sender, receiver)` | — | rfd :504, hs485d :411 | — |
| `ActivateLinkParamset` | `activateLinkParamset(address, peer, long_press)` | — | rfd :567 (hs485d does not register it, :668) | — |
| `SetTeam` | `setTeam(channel, team)` | — | rfd :840 | — |
| `GetInstallMode` | `getInstallMode()` | `int` (seconds left) | rfd :663 | `*/getInstallMode` |
| `SetInstallMode`, `…WithMode`, `…ForSerial` | `setInstallMode(on, seconds[, mode \| serial])` | — | rfd :610, :617, :625-638 | — |
| `GetKeyMismatchDevice` | `getKeyMismatchDevice(reset)` | `string` | rfd :683 | — |
| `ListBidcosInterfaces` | `listBidcosInterfaces()` | `[]BidcosInterface` | rfd :911 | `xmlrpc/BidCoS-RF/listBidcosInterfaces` |
| `SetBidcosInterface` | `setBidcosInterface(device, interface, roaming)` | — | rfd :885 | — |
| `SetInterfaceClock` | `setInterfaceClock(utc_seconds, offset_minutes)` | `bool` | rfd :1094-1098 | — |
| `SetRFLGWInfoLED` | `setRFLGWInfoLED(state)` | — | rfd :1181-1184, :1191 | — |
| `GetLGWStatus` | `getLGWStatus()` | `LGWStatus` | hs485d :596-603 | — |
| `RSSIInfo` | `rssiInfo()` | `value.Struct` | rfd :851-855, :862 | — |
| `GetServiceMessages` | `getServiceMessages()` | `[]ServiceMessage` | rfd :937 | `xmlrpc/*/getServiceMessages` |
| `GetMetadata`, `SetMetadata`, `GetAllMetadata` | `getMetadata` / `setMetadata` / `getAllMetadata` | `value.Value` / — / `value.Struct` | rfd :959, :985, :1009 | — |
| `Get/Has/Set/DeleteVolatileMetadata` | `…VolatileMetadata(data_id[, value])` | `value.Value` / `bool` / — / — | rfd :1022, :1037, :1051, :1068 | — |
| `GetVersion` | `getVersion()` | `string` | rfd :1083 | `xmlrpc/*/getVersion` |
| `GetLogLevel`, `SetLogLevel` | `logLevel([level])` | `int` | rfd :819, hs485d :566 | — |
| `ListMethods` | `system.listMethods()` | `[]string` | `src/libXmlRpc/src/XmlRpcServer.cpp:229-232` | `*/system.listMethods` |
| `MethodHelp` | `system.methodHelp(method)` | `string` | `src/libXmlRpc/src/XmlRpcServer.cpp:244-254` | — |

Request bytes: every typed call that has a golden capture is encoded and
compared with the captured request (`proc/golden_test.go`), over XML-RPC
and BIN-RPC; the XML-RPC reads also run through `hmrpctest.NewFixtureServer`,
which answers only byte-identical requests.

### Catalogue methods without a typed method

| Method | Why |
| --- | --- |
| `changeKey`, `setTempKey` | they carry the AES passphrase; secret handling is out of this package's scope |
| `system.multicall` | `hmrpc.Multicall` / `hmrpc.MulticallFlat` already cover it |
| `getSuppressedServiceMessages`, `installFirmware`, `setInstallModeWithWhitelist`, `suppressServiceMessages` | served by HmIP-RF only; no capture holds them. The WebUI shows the arguments it sends: OpenCCU-Base `www/api/methods/interface/getsuppressedservicemessages.tcl:15`, `www/config/ic_ifacecmd.cgi:367`, `www/api/methods/interface/setinstallmodehmip.tcl:55-65`, `www/api/methods/interface/suppressservicemessages.tcl:20`. |

## Decoding tolerances

Each variant is pinned by a test that reads the fixture and asserts the
kind it carries.

| Member / result | Variant | Witness | Test |
| --- | --- | --- | --- |
| `UPDATABLE` | integer from BidCos-RF, boolean from HmIP-RF and VirtualDevices; decoded as `bool`, non-zero is true | `xmlrpc/BidCoS-RF/getDeviceDescription`, `xmlrpc/HmIP-RF/getDeviceDescription` | `TestGetDeviceDescriptionBidCosRF`, `TestGetDeviceDescriptionHmIPRF` |
| `ROAMING`, `AES_ACTIVE` | integers on the wire; rfd holds both as booleans (`src/rfd/RFDevice.h:442`, `src/rfd/RFChannel.h:319`) | `xmlrpc/BidCoS-RF/getDeviceDescription`, `xmlrpc/HmIP-RF/getDeviceDescription` | same |
| `CHILDREN` of a channel | empty string from VirtualDevices, empty array from HmIP-RF, absent from rfd and CUxD; decoded as an empty list | `xmlrpc/VirtualDevices/listDevices`, `xmlrpc/HmIP-RF/listDevices` | `TestChildrenEmptyStringIsAnEmptyList` |
| `MIN` / `MAX` / `DEFAULT` of an `ENUM` | value names from VirtualDevices; rfd writes integer indices (`src/libhsscomm/HSSLogicalTypeOption.cpp:101-103`); kept as `value.Value` | `xmlrpc/VirtualDevices/getParamsetDescription_VALUES` (`LEVEL_STATUS`) | `TestEnumBoundsKeepTheirWireKind` |
| `TAB_ORDER`, `UNIT` | absent from the HmIP-RF answer; zero | `xmlrpc/HmIP-RF/getParamsetDescription_VALUES` | `TestGetParamsetDescriptionHmIPRF` |
| `ping` result | `[true]` from rfd and CUxD, `true` from HmIP-RF and VirtualDevices | `*/ping_xmlrpc` | `TestPingAcceptsArrayAndBoolean` |
| `getServiceMessages` result, none pending | empty value from rfd (the result is never set, `src/libhsscomm/HSSManager.cpp:380-393`), empty array from HmIP-RF | `xmlrpc/BidCoS-RF/getServiceMessages`, `xmlrpc/HmIP-RF/getServiceMessages` | `TestServiceMessagesEmptyAnswer` |
| `updateFirmware` result | `bool` from rfd, one-element `[bool]` from hs485d | rfd :1116, hs485d :523 (no capture) | `TestEveryMethodSendsItsArguments` |

## Kept raw for lack of a source

- `FirmwareUpdateState`: the HMIPServer's state names. `UP_TO_DATE` is
  witnessed; the WebUI also handles `NEW_FIRMWARE_AVAILABLE`,
  `DELIVER_FIRMWARE_IMAGE`, `READY_FOR_UPDATE`, `DO_UPDATE_PENDING` and
  `PERFORMING_UPDATE` (OpenCCU-Base `src/webui/www/config/ic_deviceparameters.cgi:1358-1382`)
  and names with a `LIVE_` prefix (`src/webui/www/config/ic_ifacecmd.cgi:405-419`).
  Whether that list is complete is not known.
- `DescriptionFlags` bits of HmIP-RF / VirtualDevices descriptions: the
  constants are rfd's and hs485d's.
- `LinkSourceRoles` / `LinkTargetRoles`: kept as the string sent; the format
  of a list of roles is not split.
- The `mode` argument of `getParamset` / `getValue`: rfd refuses values above
  1 and 1 for any paramset but `VALUES` (`src/rfd/RFManager.cpp:69-72`,
  `:81-84`, `:154-157`). With 1 a value arrives as a struct
  `{VALUE, UNDEFINED}`, and a parameter marked undefined that has no value as
  its default with `UNDEFINED` true
  (`src/libhsscomm/HSSParameter.cpp:252-282`).
- Log levels of `logLevel`: 0 (everything) to 6 (fatal errors only), in the
  order of `src/libelvutils/Logger.h:25`.
- `rssiInfo`: the entry `[a][b]` holds two strengths in dBm, first what `a`
  received from `b`, then what `b` received from `a`; 65536 means no data
  (`src/rfd/RFManager.cpp:1148-1171`, `:1293-1295`). No capture holds an
  answer, so the struct is returned as received.
