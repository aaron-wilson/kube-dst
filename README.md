# kube-dst

Deterministic simulation testing for Kubernetes controllers written with
[kube-rs](https://kube.rs).

kube-dst runs your **unchanged** controller against an in-memory, simulated
Kubernetes API server. Because a `kube::Client` can be built over any tower
`Service`, the simulator plugs in where the network would be: no cluster, no
containers, no wall-clock waits. The aim is to put controllers in the situations
real clusters produce and ordinary tests never do — stale caches, dropped
watches, write conflicts, crashes between two steps — driven from a seed, checked
against ground truth, and replayable exactly when something breaks.

> **Status:** early development. The simulated API server and its ground-truth
> store work today; fault injection and the simulation runner are in progress.
> APIs will change.

## Try it

Requires a stable Rust toolchain (1.95 or newer).

```sh
make test   # cargo test --workspace
make lint   # rustfmt check + clippy with warnings denied
```

## Learn more

`docs/DEEP_DIVE.md` explains the technique, the determinism rules, the fidelity
matrix (what the simulator does and does not model), and the traps.

## Prior art

kube-dst stands on research that showed how many operator bugs hide behind
stale views and partial failures: Sieve (OSDI 2022) and Acto (SOSP 2023). kube-dst
takes the idea in-process: a deterministic Rust library you run with
`cargo test`.

## License

Licensed under either of MIT or Apache-2.0, at your option.
