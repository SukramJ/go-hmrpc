# Third-party notices

go-hmrpc is licensed under the MIT License (see [`LICENSE`](LICENSE)) and has no
dependency besides Go's standard library. Its code was written in
[openccu-loom](https://github.com/SukramJ/openccu-loom), of the same owner, and
moved here. Files with portions of another project name it in their copyright
line; [docs/provenance.md](docs/provenance.md) states the rules.

## Works with portions in this tree

### OpenCCU-Base WebUI — Apache-2.0

OpenCCU-Base WebUI, Copyright eQ-3 AG and OpenCCU Contributors, Apache-2.0
([text](licenses/Apache-2.0.txt)).

- Source: <https://github.com/OpenCCU/OpenCCU-Base>, `www/api/methods.conf` at
  `fa70ac3e`; its `licenses/licenses.md` places the WebUI under the Apache
  License 2.0.
- Portions: the names, access levels, arguments and German descriptions of the
  JSON-RPC methods in `jsonrpc/methods_gen.go`, written by
  `internal/gen/jsonrpcmethods`; lines of the table and an example answer in the
  tests of `jsonrpc/`.
