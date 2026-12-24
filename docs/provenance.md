# Provenance: where a fact about the CCU comes from

go-hmrpc states facts about systems it does not own: the CCU's interface
processes, Homegear, CUxD and an openccu-lite box. Those facts end up in
code comments, in the method catalogue, in this documentation and in
consumers' decisions. A reader has to be able to check every one of them.

## The rule

1. **Open sources are cited by `path:line`.** The open parts of the CCU
   firmware live in OpenCCU-Base (rfd, hs485d, libhsscomm, the device
   description XMLs, the WebUI and its JSON-RPC API). A sentence that rests
   on them names the file and the line range.
2. **A closed component is described by its behaviour.** Its internals are
   not citable, so what this repository says about it is what it does on
   the wire, together with a **witness** a reader can rerun:
   - a golden fixture under `hmrpctest/golden/` (request and response
     bytes as a real system produced them; embedded, listed by
     `hmrpctest.Exchanges()`),
   - a fault code or HTTP status observed on the wire,
   - a log line the component writes,
   - a test in this repository that runs against a live system.
   The service's own name ("HMIPServer") is fine.
3. **No internals of a closed component appear anywhere in the
   repository**: no internal class, method or package names, no offsets,
   no tool output. That covers code, comments, documentation, tests, issues,
   pull requests and commit messages. How a behaviour was first understood
   is not part of the repository; the witness is.
4. **No firmware binaries in the working tree**, and nothing extracted from
   them. `.gitignore` lists the artefact types and the pre-commit hook
   refuses them when staged.
5. **A reference implementation is a witness, not an authority.**
   aiohomematic, openccu-loom and godevccu show how someone else read the
   protocol. Where they disagree with a capture, the capture wins.

## Writing a fact down

A comment or doc line that states behaviour names its witness in the same
sentence or the next:

```go
// The HmIP-RF process answers a getValue for an unknown address with
// fault -2 "Invalid device";
// hmrpctest/golden/xmlrpc/HmIP-RF/fault_unknown_device.response.
```

When a behaviour has no witness yet, it is not written down as fact. It
goes into an issue as an open question until a capture or a live test
settles it.

## Where the files come from

1. The second line of a file's head names the project's authors, those of
   [`AUTHORS`](../AUTHORS). A file with a portion of another project names it on
   the same line, with holder and licence:

   ```text
   // SPDX-License-Identifier: MIT
   // Copyright (C) 2026 The go-hmrpc Authors. Portions derived from <project>, Copyright <years> <holder>, <licence>.
   ```

   A portion is about five statements, members or table rows in the source's
   order that neither a protocol nor a required behaviour fixes; in doubt it is
   one. A test that names a project as where a value, a case or a behaviour is
   from has its notice too.
2. A file, or a connected part of it, that follows a source file function by
   function says so in a comment of its own:
   `// Structure: parallel to <path> (<project>) — <reason>.`
3. Comments and pages are in this project's own words. Another project is
   described, not judged. A comment or a page says what holds and why, without
   the number of a working paper.

`script/headercheck` holds this with the tests: the heads, the notices in
[THIRD-PARTY-NOTICES.md](../THIRD-PARTY-NOTICES.md), the labels, and the lists
beside it (`works.tsv`, `unheaded.tsv`, `decided.tsv`, `labelled.tsv`). It holds
what a file says, not whether it says enough: a portion without a word of it is
found by comparing with the sources, which is a read.

## Guards

`internal/guards` enforces the mechanical part on every test run:

- `TestNoClosedFirmwareInternalsInGoComments` and
  `TestNoClosedFirmwareInternalsInMarkdown` reject package-qualified class
  citations and disassembly vocabulary in comments, Markdown and the JSON
  files under `docs/`.
- `TestDocPurity` keeps tracking tags, audit IDs, date stamps and German
  words out of code comments; `TestDocPurity_MarkdownRefsExist` and
  `TestMarkdownLinksValid` keep references resolvable.

The guards catch the shapes; the reviewer checks the witness.
