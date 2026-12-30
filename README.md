# go-hmrpc

A pure-Go implementation of the **Homematic RPC interfaces**: XML-RPC,
BIN-RPC and the CCU's JSON-RPC API, the callback protocol a CCU pushes
events through, and the HTTP API of an openccu-lite box.

- **Complete, not a subset**: the goal is every method of every interface
  process a CCU exposes (HmIP-RF, BidCos-RF, VirtualDevices, CUxD), plus
  Homegear and openccu-lite, each backed by a source and a wire fixture.
  BidCos-Wired and HmIP-Wired are accepted by configuration; BidCos-Wired's
  methods are read from hs485d's source, and neither is witnessed by a
  fixture or a live run.
- **Tested against real wire bytes**: golden fixtures captured from real
  systems are the oracle, not round trips through the module's own codec.
- **Standard library only**, no CGo, MIT licensed.

> **Status: v0.x.** The code comes from
> [openccu-loom](https://github.com/SukramJ/openccu-loom), which uses this
> module for its CCU connection (openccu-loom
> [ADR 0093](https://github.com/SukramJ/openccu-loom/blob/main/docs/adr/0093-homematic-rpc-shared-module.md)).
> The API can change until v1.0.0; [CHANGELOG.md](./CHANGELOG.md) records
> what each release changes.

## Install

```sh
go get sukramj.dev/go-hmrpc
```

## Documentation

- [docs/architecture.md](./docs/architecture.md) — package map and layering
- [docs/testing.md](./docs/testing.md) — test layers, fixtures, conformance
- [docs/provenance.md](./docs/provenance.md) — how facts about the CCU are sourced
- API reference: [pkg.go.dev/sukramj.dev/go-hmrpc](https://pkg.go.dev/sukramj.dev/go-hmrpc)

## Development

```sh
make setup   # tooling and git hooks
make check   # vet, gofumpt, golangci-lint, tests with -race
```

Contributions come under the
[Developer Certificate of Origin](https://developercertificate.org/):
sign off every commit (`git commit -s`). See [CLAUDE.md](./CLAUDE.md) for
the project's rules and [AI_POLICY.md](./AI_POLICY.md) for the policy on
AI-assisted contributions.

## Security

The callback protocols carry no authentication: set
`receiver.Config.PeerAllowlist` so that only the CCU's address is admitted.
Report a vulnerability privately, see [SECURITY.md](./SECURITY.md).

## License

[MIT](./LICENSE)
