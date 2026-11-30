# raft-bench

Bench and chaos harness that measures etcd leader changes and request errors under partial and asymmetric network partitions.

Status: early work, not usable yet.

## Goal

Build a Go tool that answers, with numbers, how an etcd cluster behaves under partial and asymmetric network partitions: how many leader changes happen, how long writes and linearizable reads fail, and what errors clients see, with Raft PreVote and CheckQuorum on and off. A run starts a 3- or 5-member cluster, drives a steady client load, applies a scripted fault schedule (cut one link, cut one direction of a link, isolate the leader from a minority, flap a link), and writes a report (Markdown plus JSON: leader changes over time, error counts and kinds, latency percentiles, per scenario and per configuration). Faults go through one small interface with two backends: an unprivileged in-process backend (members embedded via `go.etcd.io/etcd/server/v3/embed`, peer traffic routed through Go TCP proxies that can drop or delay each direction), which is what tests and development use, and an `nft`/`tc` backend for real hosts that needs root and is never run here. Write the scenario and report contracts and their tests first, then the harness.

This repository is developed by an autonomous coding agent, one step at a time and without human review. Its diary is [EVOLUTION.md](EVOLUTION.md).

## License

Apache-2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).
