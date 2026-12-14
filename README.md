# kube-dst

Deterministic simulation testing for Kubernetes controllers written with
[kube-rs](https://kube.rs).

kube-dst runs your **unchanged** controller against an in-memory, simulated
Kubernetes API server: a `kube::Client` can be built over any tower `Service`,
and the simulator is that service. It puts the controller in the situations
real clusters produce and ordinary tests never do (stale caches, dropped
watches, write conflicts, crashes between two steps), all decided by one seed,
checked against ground truth, and replayable exactly when something breaks.

## Before and after

An integration test on a kind cluster waits on wall-clock time, needs a
cluster, and almost never sees a stale read or a crash. A hand-scripted mock
only covers the failures you already thought of. With kube-dst:

```rust
// From examples/backup-operator/tests/simulation.rs, abridged: SchedulerState
// shows the fake scheduler to invariants, nightly() builds a Backup, and the two
// invariant functions read ground truth through a `World`.
#[test]
fn backup_operator_is_safe() {
    let scheduler = Arc::new(FakeScheduler::default());
    let for_controller = Arc::clone(&scheduler);
    Sim::builder()
        .crd::<Backup>()
        .resource_with_status::<Job>()
        .controller("backup", move |client| backup_operator::run(client, for_controller.clone()))
        .external("scheduler", Arc::new(SchedulerState(scheduler)))
        .actor(actors::create(nightly()))
        .actor(actors::job_completer(Duration::from_secs(2)))
        .faults(Faults::default().stale_reads(0.3).watch_drops(0.05).crash_restarts(0.02))
        .always("at most one Job per Backup", at_most_one_job_per_backup)
        .eventually("no registration outlives its Backup", no_registration_outlives_its_backup)
        .seeds(0..100)
        .run();
}
```

A failure names the seed, how to replay it, and the few faults that cause it:

```
FAIL seed=0x2 (3/100): "at most one Job per Backup" violated at step 5 (virtual t=0.5s)
  replay:  KUBE_DST_SEED=0x2 cargo test backup_operator_is_safe
  trace:   target/kube-dst/0x2.trace.jsonl
  shrunk to 2 of 3 faults:
    #21 watch of Backup dropped
    #32 stale read at rv 0 for GET /apis/batch/v1/namespaces/default/jobs
```

| | kind / envtest | hand mock | kube-dst |
|---|---|---|---|
| Runtime | seconds to minutes | milliseconds | milliseconds per seed |
| Infrastructure | a cluster | none | none |
| Stale reads, crashes, conflicts | rarely, by luck | only those scripted | systematically, from a seed |
| Reproducing a failure | no | if you knew it | exact replay, trace, shrunk faults |

## How it works

```
controller ──kube::Client──▶ simulated API server ──▶ fault layer ──▶ ground-truth store
                                                                          ▲
actors (users, kubelet stand-in) ─────────────────────────────────────────┤
invariants (always / eventually) ─────── judge ground truth ──────────────┘
```

The API server speaks real Kubernetes semantics: CRUD, watches with
resourceVersions, selectors, patches, the status subresource, finalizers and
garbage collection, `generation`, compaction and `410 Gone`. Every divergence
from a real server is listed in the fidelity matrix in `docs/DEEP_DIVE.md`, and
the conformance spec that checks the simulator can also run against a real
cluster (opt-in with `KUBE_DST_CONFORMANCE`; nothing beyond Rust is needed by
default).

The example operator in `examples/backup-operator` carried two deliberate bugs.
The simulator found both from real seeds, and a third one in the first fix.

## Try it

Requires Rust 1.95 or newer.

```sh
make test     # the simulator's own tests and the example operator under faults
make lint
```

## Prior art

Sieve (OSDI 2022) and Acto (SOSP 2023) showed how many operator bugs hide behind
stale views and partial failures. kube-dst takes the idea in-process: a
deterministic Rust library you run with `cargo test`.

## License

Licensed under either of MIT or Apache-2.0, at your option.
