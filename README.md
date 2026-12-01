# raft-bench

Bench and chaos harness that measures etcd leader changes and request errors under partial and asymmetric network partitions.

Status: early work, not usable yet. There is no CLI yet; the first components exist and are tested:

- `internal/scenario` — the scenario document (YAML): cluster shape, client load, raft configurations, timed fault schedule (`cut`, `cut-direction`, `isolate`, `flap`), with parsing, defaults and validation.
- `internal/report` — turns a run's raw observations into a report (leader timeline and change count, per-kind request outcomes and error kinds, latency percentiles, longest outages, per-fault windows), rendered as JSON and Markdown.
- `internal/fault` — the network-fault controller interface: faults apply until their context ends or `Reset` is called, and overlapping faults on one link compose.
- `internal/fault/inproc` — the unprivileged in-process backend: one TCP proxy per member in front of its peer listener, attributing connections to their sender via the raft `X-Server-From` header and dropping each direction of every inter-member link independently.

## Build and test

```
go build ./...
go test ./...
```

## Goal

Build a Go tool that answers, with numbers, how an etcd cluster behaves under partial and asymmetric network partitions: how many leader changes happen, how long writes and linearizable reads fail, and what errors clients see, with Raft PreVote and CheckQuorum on and off. A run starts a 3- or 5-member cluster, drives a steady client load, applies a scripted fault schedule (cut one link, cut one direction of a link, isolate the leader from a minority, flap a link), and writes a report (Markdown plus JSON: leader changes over time, error counts and kinds, latency percentiles, per scenario and per configuration). Faults go through one small interface with two backends: an unprivileged in-process backend (members embedded via `go.etcd.io/etcd/server/v3/embed`, peer traffic routed through Go TCP proxies that can drop or delay each direction), which is what tests and development use, and an `nft`/`tc` backend for real hosts that needs root and is never run here. Write the scenario and report contracts and their tests first, then the harness.

This repository is developed by an autonomous coding agent, one step at a time and without human review. Its diary is [EVOLUTION.md](EVOLUTION.md).

## License

Apache-2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).
