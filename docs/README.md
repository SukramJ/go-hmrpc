# go-hmrpc developer documentation

| Document | Content |
| --- | --- |
| [architecture.md](./architecture.md) | package map, layering, what the module leaves to its consumers |
| [provenance.md](./provenance.md) | where a fact about the CCU comes from, and how it is cited |
| [testing.md](./testing.md) | test layers, golden fixtures, conformance suite, gates |
| [errors.md](./errors.md) | sentinels, fault codes, what "transient" means |
| [methods.md](./methods.md) | every XML-RPC / BIN-RPC method of the interface processes: processes, effect, resend safety, Homegear, arguments (generated) |

Planned with the slices that bring the code: one reference per protocol
(`xmlrpc.md`, `binrpc.md`, `jsonrpc.md`, `callback.md`, `occulited.md`).

