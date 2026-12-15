# tabnas-transduce

<!-- tabnas-badges -->
[![npm](https://tabnas.github.io/status/badges/transduce-npm.svg)](https://www.npmjs.com/package/@tabnas/transduce)
[![CI](https://github.com/tabnas/transduce/actions/workflows/ci.yml/badge.svg)](https://github.com/tabnas/transduce/actions/workflows/ci.yml)
[![go](https://tabnas.github.io/status/badges/transduce-go.svg)](https://pkg.go.dev/github.com/tabnas/transduce/go)
[![crates.io](https://tabnas.github.io/status/badges/transduce-crate.svg)](https://crates.io/crates/tabnas-transduce)
[![tabnas standard](https://tabnas.github.io/status/badges/transduce-standard.svg)](https://tabnas.github.io/status/)
<!-- /tabnas-badges -->

Streaming transducers over any [tabnas](https://github.com/tabnas/parser)
parser: a parse becomes a stream of source events; selectors pick out the
scopes that matter; the table transducer turns selected metadata and rows
into a flat, budgeted table protocol that a renderer such as
[tabnas-render](https://github.com/tabnas/render) writes as CSV or JSON.
The declarative language that composes all of this is
[tabnas-alchemy](https://github.com/tabnas/alchemy), and the `dmog`
command ([tabnas/dmog](https://github.com/tabnas/dmog)) exposes it from
the command line.

```
tabnas parse ──rule passes──▶ format's part ──▶ JsonEvents/1 ──▶ router/captures ──▶ TableRows/1 ──▶ renderer ──▶ text
```

- **Any parser.** The source events come from the engine's rule
  subscribers, so every tabnas grammar (JSON, JSON Lines, jsonic, YAML,
  TOML, CSV, XML, …) feeds the same transducers. A format whose package
  ships a transducer part streams through it, over the rule passes
  `ParserEventSource` delivers, from a reader a window at a time where
  the grammar declares one, with the engine's arrays emptied behind the
  stream on request; the rest are walked whole. Every token a pass
  carries has its byte offset, and a part that asks for them also gets
  the tokens the parser did not take (white space, line breaks,
  comments), in source order among the passes. JSON Lines and CSV
  stream so too, so memory stays flat whatever the file's size. Every
  port read those two with line sources, a record or a chunk of records
  at a time, and streamed the grammars its differential suite verified
  by inferring events from the rule events, until steps 12 and 13 of
  alchemy's streaming plan.
- **Bounded by contract.** Retained values are measured against named
  limits as they are built; a breach fails with the limit's name, never
  a silent fallback to a bigger algorithm.
- **Synchronous and push-based.** Stages are sinks called from inside the
  parse; a slow writer slows the parser. No queues, no threads, no
  hidden buffers.

Rust only for now; TypeScript and Go ports follow the fleet's usual path
later.

## Layout

| Path | What it is |
|---|---|
| [`rs/`](rs/) | the `tabnas-transduce` crate (library `tabnas_transduce`) |
| [`docs/architecture.md`](docs/architecture.md) | the design, and what was measured before it |
| [`docs/reference.md`](docs/reference.md) | the protocols, types and codes |
| [`docs/translation.md`](docs/translation.md) | any format to any other: per-format parts a host composes, and the pilot |
| [`test/spec/`](test/spec/) | the shared fixtures every runtime runs ([`docs/reference.md`](docs/reference.md#shared-fixtures)) |
| [`DIVERGENCE.md`](DIVERGENCE.md) | what a runtime may do differently |
| [`ci/rust/run.sh`](ci/rust/run.sh) | the gate CI runs |

## Build and test

Every dependency comes from its registry, at a published release: the
Rust crate takes alchemy's shared types, the engine and, for the tests,
the grammars and the fixture runner from crates.io, at the versions
`rs/Cargo.lock` records; the TypeScript and Go ports take theirs from npm
and the Go module proxy. The grammars' own test files, which the prune
suites read, are vendored in `test/fixtures/` at the same releases. No
checkout beside this one is needed, and none is committed.

```bash
make build
make test
```

Contributors and agents: read [`AGENTS.md`](AGENTS.md).

## License

MIT. Copyright (c) Richard Rodger.
