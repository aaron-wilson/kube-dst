# kube-dst deep dive

What this is: the technical write-up behind kube-dst — the seam that lets an
unchanged kube-rs controller run against a simulated API server, how the
simulator stays deterministic, where it deliberately differs from a real
cluster, and the traps that are easy to fall into when building something like
it. Read it if you want to use kube-dst with confidence, contribute to it, or
apply the same technique to another client library.

## Technique

### The seam: `kube::Client` over any tower `Service`

A kube-rs controller does all of its I/O through a `kube::Client`. That client
does not own a network stack; it is built over any tower service:

```rust
// kube-client 5.3, abridged
pub fn new<S, B, T>(service: S, default_namespace: T) -> Client
where
    S: Service<Request<kube::client::Body>, Response = Response<B>> + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Into<BoxError>,
    B: http_body::Body<Data = bytes::Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
    T: Into<String>,
```

kube-dst's `ApiServer` implements exactly that service. Requests never leave the
process: the client serializes a typed call (`Api<ConfigMap>::create`) into an
HTTP request, the simulator routes it by path and verb, applies it to an
in-memory store, and answers with the JSON body a real API server would send.
The controller cannot tell the difference, which is the point: the code under
test is the code you ship.

```rust
use k8s_openapi::api::core::v1::ConfigMap;
use kube_dst::{ApiServer, Cluster, Registry};

let mut registry = Registry::new();
registry.register::<ConfigMap>();
let client = ApiServer::new(Cluster::new(0), registry).client("default");
// `client` is an ordinary kube::Client: hand it to the controller unchanged.
```

`Client::new` wraps the service in a tower `Buffer`, which spawns a worker task,
so the client must be created inside a tokio runtime.

### The simulated API server

The request path is short and boring on purpose:

1. **Route.** `/api/{version}/...` (core group) and `/apis/{group}/{version}/...`
   are parsed into group, version, optional namespace, resource plural, optional
   name, and optional subresource. Only registered resource types are served;
   anything else is `404 NotFound`, as on a real server.
2. **Dispatch by verb.** `GET` on a name is a read, `GET` on a collection is a
   list, `POST` on a collection is a create, `PUT` on a name is a replace,
   `DELETE` on a name is a delete, `PATCH` on a name is a patch. `GET`, `PUT`
   and `PATCH` on `{name}/status` read the object and change only its status.
3. **Apply to ground truth.** The store holds every object as JSON keyed by
   group/version/kind, namespace and name in ordered maps. It assigns `uid`,
   `resourceVersion` and `generateName` suffixes, and enforces the same
   optimistic-concurrency rules a real API server does.
4. **Answer like Kubernetes.** Success returns the stored object (`201` on
   create, `200` otherwise). Failure returns a `Status` object with the real
   code and reason — `404 NotFound`, `409 AlreadyExists`, `409 Conflict`,
   `400 BadRequest`, `422 Invalid` — so client-side error handling such as
   "retry on conflict" or "ignore already-exists" is exercised for real.

### Watch: replaying a log, then following it

Controllers do not poll; they list once and then watch. A watch is a long-lived
`GET ...?watch=true&resourceVersion=N` whose response body never ends on its
own: it is a stream of newline-delimited JSON `WatchEvent`s
(`{"type":"ADDED","object":{...}}`), which kube-client reads line by line.

The simulator makes this cheap by keeping an append-only **event log** next to
the store: every committed create, real change, and delete is recorded with the
`resourceVersion` it produced and the object as it stood right after. A watch
then has two phases:

1. **Replay.** Send every logged change after `N` for the watched kind and
   namespace. Without a version (or `0`), send the current objects as synthetic
   `ADDED` events instead, as a real server does.
2. **Follow.** Park until the store changes, then send the new log entries.
   Each store write wakes every parked watch through a tokio `Notify`; a watch
   registers for the next wake-up *before* reading the log, so a write that
   lands between the read and the wait still wakes it.

The stream ends when `timeoutSeconds` elapses — in tokio time, so under a paused
clock a 290-second watch "lasts" 290 virtual seconds and costs nothing. kube's
`watcher` then re-watches from the last version it saw, exactly as against a real
cluster. Streaming lists (`sendInitialEvents=true`) are supported: the initial
`ADDED` events are followed by the bookmark annotated
`k8s.io/initial-events-end` that tells the client its cache is complete.

### The simulation runner

The server alone is a fake. The runner turns it into a test: it builds the
cluster from a seed, starts each controller from a factory that receives an
ordinary `kube::Client`, starts the actors, and checks every invariant after
every change to ground truth.

```rust
Sim::builder()
    .crd::<Backup>()
    .resource_with_status::<Job>()
    .controller("backup", move |client| backup_operator::run(client, scheduler.clone()))
    .actor(actors::create(nightly))
    .actor(actors::job_completer(Duration::from_secs(2)))   // stand-in for the kubelet
    .always("at most one Job per Backup", at_most_one_job_per_backup)   // judged on ground truth
    .seed(7)
    .run();
```

A test usually runs a world over a range of seeds (`.seeds(0..100)`), stopping
at the first failure. The report names the seed, its place in the sweep, the
broken invariant, the step and virtual time, a command that replays exactly
that seed, and a saved JSON-lines trace:

```
FAIL seed=0x2 (3/100): "at most one Job per Backup" violated at step 5 (virtual t=0.5s)
  replay:  KUBE_DST_SEED=0x2 cargo test backup_operator_is_safe
  trace:   target/kube-dst/0x2.trace.jsonl
```

Under the replay lines the report lists the failure *shrunk*: the fewest of
the faults that fired which, on their own, still break the same invariant from
the same seed. Every fault decision in a run is numbered as it is reached,
whether or not it fires. A replay can be told to let only some numbered
decisions fire; all the random draws are still made, so everything else is
decided exactly as before. Delta debugging (Zeller's ddmin) then searches for
the smallest such set, within a budget of 200 runs. For the planted duplicate
Job above it keeps two of three:

```
  shrunk to 2 of 3 faults:
    #21 watch of Backup dropped
    #32 stale read at rv 0 for GET /apis/batch/v1/namespaces/default/jobs
```

`KUBE_DST_SEED` overrides the test's seed range, so the replay runs that one
seed and nothing else; `KUBE_DST_TRACE_DIR` moves the traces. The test name in
the replay command comes from the test harness, which names each test's thread
after the test.

A run has two phases. In the first, faults are on for a fixed span of virtual
time and `always` invariants are checked after every change. In the second,
every fault but latency is off, and the run waits until the world settles:
nothing (no request, no change, no actor event) for five virtual seconds. Then
the `eventually` invariants are judged once, on that settled state. Safety
("never two Jobs") belongs in `always`; progress ("every Backup completes",
"no registration outlives its Backup") belongs in `eventually`, because a
correct controller may legitimately be mid-way through its work when a fault
hits. A world that never settles is reported as such.

Controllers often depend on services outside the cluster. Their fakes are the
user's, but the simulator needs to see their state: a fake registered as an
`ExternalService` appears in the `World` next to the cluster's objects, so an
invariant can say "every registration belongs to a Backup that still exists".
Each run starts by resetting it, so one fake serves many seeds.

Actors write to ground truth directly rather than through the API, so the
simulated user and the stand-in kubelet are never the ones the faults are
aimed at. Invariants see a `World`, a typed read-only view of
ground truth, never a controller's cache. They run while the store is still
locked after each change, so they judge exactly the state that change produced.
The first violation stops the run and reports the seed, the invariant, the
resourceVersion of the change that broke it, the virtual time, and a JSON-lines
trace of every request, store change and actor event.

### One semantics spec, many servers

API-server behavior is checked by a conformance spec: plain async functions that
take any `kube::Client` and assert on observable behavior (create, read, list,
replace with a stale version, delete, naming, custom resources, cluster-scoped
kinds). The simulator must pass the same functions a real cluster passes, which
keeps "the simulator says so" honest. The same checks run against a real API
server when asked to, each in a fresh namespace. They are ignored by default
and need `KUBE_DST_CONFORMANCE` to name a plain-HTTP API endpoint, such as the
one `kubectl proxy` serves, so the test client needs no credentials or TLS of
its own. Two scripts provide a throwaway cluster and run the checks: one in a
local Docker container (k3s, kubectl inside the container), one on a small EC2
instance reached through an SSH tunnel:

```sh
make conformance-docker    # needs Docker
make conformance-ec2       # needs the AWS CLI and ssh; removes what it creates
```

Any check that fails there marks a difference to fix in the simulator or to add
to the fidelity matrix below.

## Determinism

A failure is only useful if it replays. The rules that make that true:

- **Ordered state.** Objects live in `BTreeMap`s, so lists come back in the same
  order every run. JSON objects use `serde_json`'s default map, which is also
  ordered.
- **Seeded randomness only.** Every server-side random choice (`generateName`
  suffixes, `uid`s) draws from a ChaCha8 RNG seeded from the run's seed. No OS
  randomness, no wall-clock time.
- **Virtual time.** Watch timeouts run on tokio's clock, never the wall clock,
  so a paused runtime advances them instantly and identically every run. When a
  client sends no `timeoutSeconds`, the simulator uses a fixed 30 minutes where a
  real server would pick a random duration.
- **No randomness hidden in primitives.** tokio's `watch` channel picks the
  shard a waiter registers on with a thread-local random number, which makes
  wake-up order differ between runs. Watches are woken through a `Notify`
  instead, which wakes waiters in a fixed order.
- **Seeded dependency jitter.** kube-runtime builds its retry backoff with the
  `backon` crate, which draws jitter from the thread's `fastrand` generator.
  kube-dst depends on `fastrand` only to reach that generator: the runner seeds
  it from the run's seed, so even a controller's retry timing replays. The
  pinned `fastrand` must stay the version `backon` resolves to, or the seed
  lands in a generator nobody draws from.
- **A clock on the grid.** A paused tokio clock starts a fraction of a
  millisecond off the timer wheel's millisecond grid, by however long the
  runtime took to start. The runner sleeps one virtual millisecond before
  anything else, which puts the clock on the grid.
- **Checked, not assumed.** The determinism test runs the example operator with
  one and two Backups, under stale reads, watch faults, compaction and crashes,
  eleven times each and requires identical traces; six
  Backups gave identical traces in 100 repeats and in five separate processes.
  kube-runtime still keeps in-flight reconciles in a `HashMap` with a per-process
  random hasher. No divergence has been observed from it, but it is the first
  suspect if one appears.
- **Same seed, same names.** Two clusters built from the same seed hand out the
  same generated names in the same order, which is what lets a trace from one run
  line up with its replay.

## Fault model

Faults sit between the router and the store, and only on the path from a
controller's client. Actors and invariants reach ground truth directly, so the
simulated user never suffers the faults aimed at the code under test. Fault
decisions come from their own seeded stream, separate from the one that picks
generated names and uids: turning a fault on does not reshuffle anything else.
Every decision is written to the trace next to the request it hit.

| Fault | What happens | Real-world cause it models |
|---|---|---|
| Latency | each request waits a uniformly drawn virtual time | network, API server load |
| Injected `409 Conflict` | a write is rejected without being tried | another client updated the object first |
| Injected `429 TooManyRequests` | a write is rejected without being tried | API priority and fairness throttling |
| Injected `500 InternalError` | a write is rejected without being tried | etcd or API server trouble |

Read and watch faults model the caches between a controller and etcd:

| Fault | What happens | Real-world cause it models |
|---|---|---|
| Stale read | a read that allows a cached answer (`resourceVersion=0`, or "not older than N") is served from a state that really existed, up to 30 resourceVersions back by default | the API server's watch cache lagging etcd, HA API servers |
| Watch delay | a batch of watch events is held back, order preserved | slow watchers, a busy API server |
| Watch drop | a watch stream ends before its timeout | connection resets, API server restarts |
| Compaction | history older than one period is forgotten; resuming from it is `410 Gone` | etcd compaction |
| Crash and restart | after a request, the controller's process may die before it sees the answer; it restarts from its factory after a second, with empty caches | OOM kill, node drain, rollout |

Past states are not invented. Every change in the event log keeps the object
as it was before, so the state at any version still in the log is rebuilt by
undoing the changes after it. A consistent read, one with no
`resourceVersion`, is never stale, because a real API server sends it to etcd.

Injected errors never apply the write: they model a request the server turned
away, not one whose answer was lost. With conflicts at 10%, throttling at 5% and
server errors at 5%, the example operator retried through every injected error
on seeds 0–19 and each Backup still got exactly one Job. These faults alone do
not expose its planted duplicate-Job bug, which needs a stale view to trigger.

## Bugs found

### Duplicate Job under a stale cache (planted)

The example operator's first planted bug: it looks for its Backup's Job with a
list that may be answered from cache (`resourceVersion=0`), and creates a Job
with `generateName` when it finds none. The default fault-free run, and the runs
with injected write errors, never show it. With stale reads at 30%, watch drops
at 5%, watch delays at 10% and compaction every 10 seconds, 41 of seeds 0–99
broke "at most one Job per Backup" (9 more failed "every Backup is registered
and done" once the world settled). Seed `0x2`, from the trace:

```
{"change":"ADDED","object":"Job default/nightly-6lsh8","rv":3,"t_ms":40}
{"client":"backup","request":"POST /apis/batch/v1/namespaces/default/jobs?","status":201,"t_ms":40}
{"change":"MODIFIED","object":"Backup default/nightly","rv":4,"t_ms":50}
{"client":"backup","request":"PUT /apis/backup.example.com/v1/namespaces/default/backups/nightly/status?","status":200,"t_ms":50}
{"client":"backup","fault":"watch of Backup dropped","t_ms":50}
{"client":"backup","fault":"watch of Backup delayed 473 ms","t_ms":57}
{"client":"backup","request":"PUT /apis/backup.example.com/v1/namespaces/default/backups/nightly/status?","status":409,"t_ms":63}
{"client":"backup","fault":"stale read at rv 0","request":"GET /apis/batch/v1/namespaces/default/jobs?&labelSelector=backup.example.com%2Fbackup%3Dnightly&resourceVersion=0&resourceVersionMatch=NotOlderThan","status":200,"t_ms":540}
{"change":"ADDED","object":"Job default/nightly-qvdck","rv":5,"t_ms":544}
{"step":5,"t_ms":544,"violated":"at most one Job per Backup"}
```

The first reconcile creates `nightly-6lsh8` and writes its status. The Backup
watch drops before delivering that write (and the watch that replaces it is
held back), so the next reconcile works from an old copy of the Backup and its
status write conflicts. The retry lists Jobs from cache, gets a state from
before `nightly-6lsh8` existed, and creates `nightly-qvdck`. A fixed Job name
would have turned the second create into a harmless `409 AlreadyExists`.

**Fixed** by naming the Job `{backup}-run`. The buggy variant is kept behind a
flag, and seed `0x2` still breaks it the same way, which proves the faults that
found it still do.

### Leaked registration after a crash (planted)

The example operator's second planted bug: when a Backup is deleted it removes
its finalizer first and unregisters from the external scheduler second. With
controller crashes at 5% per request and the Backup deleted 20 seconds in, 6 of
seeds 0–99 ended with the Backup gone and its registration still in the
scheduler. Seed `0x1`, from the trace:

```
{"actor":"delete-nightly","detail":"nightly","event":"deleted","t_ms":20000}
{"change":"MODIFIED","object":"Backup default/nightly","rv":8,"t_ms":20003}
{"change":"DELETED","object":"Backup default/nightly","rv":9,"t_ms":20003}
{"change":"DELETED","object":"Job default/nightly-run","rv":10,"t_ms":20003}
{"client":"backup","request":"PUT /apis/backup.example.com/v1/namespaces/default/backups/nightly?","status":200,"t_ms":20003}
{"fault":"crash before the response was seen","t_ms":20003}
{"client":"backup","event":"crashed","incarnation":1,"t_ms":20003}
{"client":"backup","event":"restarted","t_ms":21003}
```

The `PUT` that drops the finalizer is the last thing the operator does: the
API server completes the deletion (and collects the Job), the process dies
before it sees the answer, and the restarted process finds no Backup and
therefore nothing to clean up. Unregistering first, idempotently, closes the
window.

**Fixed** by unregistering before dropping the finalizer; seed `0x1` still
breaks the kept buggy variant.

### A Backup stuck in Running after the duplicate-Job fix (found, not planted)

The first fix for the duplicate Job kept the cached list and treated a
`409 AlreadyExists` on create as "the Job exists, so the Backup is Running".
The simulator rejected it: on seed `0x1` of the stale-read sweep, "every Backup
is registered and done" failed after the world settled.

```
{"change":"MODIFIED","object":"Job default/weekly-run","rv":10,"t_ms":4000}
{"client":"backup","fault":"stale read at rv 5","request":"GET /apis/batch/v1/namespaces/default/jobs?&labelSelector=backup.example.com%2Fbackup%3Dweekly&resourceVersion=0&resourceVersionMatch=NotOlderThan","status":200,"t_ms":4012}
{"client":"backup","request":"POST /apis/batch/v1/namespaces/default/jobs?","status":409,"t_ms":4016}
{"event":"faults off","t_ms":60000}
{"event":"settled","t_ms":65000}
{"step":11,"t_ms":65000,"violated":"every Backup is registered and done"}
```

The Job `weekly-run` completed at 4.0 s. The reconcile that this woke read a
stale list from before the Job existed, tried to create it, got `409`, and
concluded "Running". Its status already said Running, so it wrote nothing and
waited for the next change, which never came: the Job had already finished.
The operator now reads its Job by name with a consistent read, and after an
unexpected `409` it requeues instead of guessing. With that change every
fault at once (stale reads, watch drops and delays, compaction, injected
errors, crashes) passes seeds 0–999.

## Fidelity matrix

Where the simulator deliberately matches a real API server, and where it does not
yet.

| Behavior | Simulator | Notes |
|---|---|---|
| Create with `name` or `generateName` | ✓ | Suffix alphabet matches the API server; collisions retry, then `409 AlreadyExists`. |
| `uid`, `resourceVersion` assignment | ✓ | `resourceVersion` is a global counter, as with etcd revisions. |
| Replace with stale `resourceVersion` | ✓ | `409 Conflict`. |
| Replace without `resourceVersion` | ✓ | Unconditional, as for most built-in kinds. |
| Replace with an identical object | ✓ | No-op: the version does not change. |
| Namespace / name mismatch between URL and body | ✓ | `400 BadRequest`. |
| Unregistered resource types | ✓ | `404 NotFound`. |
| `dryRun` | refused | `400 BadRequest` rather than a write that would wrongly persist. |
| Label selectors | ✓ | `=`, `==`, `!=`, `in`, `notin`, exists, `!` not-exists; on list and watch. Set-based `>`/`<` are refused with `400`. |
| Field selectors | ✓ | `metadata.name` and `metadata.namespace` with `=`, `==`, `!=`; any other field is `400`, as for most kinds on a real server. |
| Watch with a selector | ✓ | An object that starts matching arrives as `ADDED`, one that stops matching as `DELETED`. |
| `metadata.generation` | ✓ | 1 on create; +1 when anything outside `metadata` and `status` changes; never on status writes; clients cannot set it. |
| `creationTimestamp`, `deletionTimestamp` | ✓ | Virtual time from a fixed epoch (2026-01-01T00:00:00Z), so replays agree; server-owned. |
| Finalizers | ✓ | DELETE marks the object (`deletionTimestamp`, generation +1); removing the last finalizer deletes it; no finalizers may be added while terminating. |
| ownerReference garbage collection | ✓ | Background, Foreground and Orphan. Dependents with no other living owner are deleted in the same step as their owner, recursively; a real cluster's collector does this asynchronously, seconds later. |
| DELETE preconditions | ✓ | `uid` and `resourceVersion`; a mismatch is `409 Conflict`. `gracePeriodSeconds` is ignored. |
| Multiple stored versions per kind | ✗ | One version per kind; no conversion. |
| Watch from a version, or from current state | ✓ | Replayed from the event log, then followed live; ends at `timeoutSeconds`. |
| Streaming lists (`sendInitialEvents`) | ✓ | Initial `ADDED` events, then the initial-events-end bookmark. |
| Periodic watch bookmarks | ✗ | Not sent; clients resume from the last event's version instead. |
| `410 Gone` / event-log compaction | ✓ | Opt-in periodic compaction keeps one period of history. A watch from a forgotten version gets an `ERROR` event with code 410, then the stream ends; an exact list gets HTTP 410. |
| List and get `resourceVersion` semantics | ✓ | Unset: consistent read. `0`: any state, possibly stale. `N` / `NotOlderThan`: at least N. `Exact`: exactly N. A version newer than the store is `504 Timeout` at once; a real server first waits about three seconds for its cache. |
| Watch from a version newer than the store | ✓ | An `ERROR` event with code 504, then the stream ends. |
| List pagination (`limit`, `continue`) | ✗ | `limit` is ignored; every list returns all matches in one page. |
| Status subresource | ✓ | For kinds registered with one: `GET` and `PUT` on `/status`; the main endpoint ignores `status`, the status endpoint ignores everything else. A custom resource is registered with its `CustomResourceDefinition`, which says whether it has one. |
| Other subresources (`/scale`, `/finalize`, ...) | ✗ | `404 NotFound`. |
| JSON merge patch (RFC 7396) | ✓ | On the object and on `/status`. A `resourceVersion` in the patch is a precondition. |
| JSON patch (RFC 6902) | ✓ | All or nothing; a failed `test` or bad path is `422 Invalid`, a malformed document `400`. The status codes are best-effort. |
| Server-side apply | approximated | Merge patch that creates a missing object. Field managers and ownership conflicts are not tracked; `force` is ignored. |
| Strategic merge patch | refused | `415 UnsupportedMediaType`. A real server refuses it for custom resources but accepts it for built-in kinds. |
| Query parameters | ✓ | Form-decoded (`%XX`, `+` as space), as kube-client encodes them. |
| Namespaces must exist before objects are created in them | ✗ | Any namespace is accepted; `Namespace` objects are not consulted. |
| Admission webhooks, RBAC, schema validation | ✗ | Out of scope. |

## Traps

- **Status is a separate write path, and the store has to know it.** For a kind
  with a status subresource, a real API server ignores `status` on the main
  endpoint and ignores everything except `status` on `/status`. A simulator that
  lets a plain replace write status will happily pass a controller that would
  never update status on a real cluster. The rule lives in the store, not the
  router, so writes that bypass HTTP obey it too.

- **`/api/v1/namespaces/{name}` is not a namespaced path.** It addresses the
  `Namespace` object itself (and `.../status`, `.../finalize` its subresources),
  while `/api/v1/namespaces/{ns}/configmaps` is a namespaced collection. A router
  that treats every `namespaces/` prefix as "namespaced" misroutes both.
- **Never pick a Kubernetes version in a library.** `k8s-openapi` needs exactly
  one version feature enabled across the whole build. A library that enables one
  collides with the application's choice; enable it only in dev-dependencies.
- **A selected watch is not a filtered watch.** Dropping events whose object
  does not match the selector looks right and is wrong: when a label change moves
  an object out of the selection, the watcher must hear `DELETED`, or its cache
  keeps an object it should have forgotten. kube-dst keeps the previous state of
  every changed object in its event log so it can report entering and leaving
  the selection the way a real server does.
- **A patch is a replace in disguise.** It is tempting to apply a patch
  straight to the stored object. Doing that skips every rule a replace enforces:
  the `resourceVersion` precondition, server-owned fields, and the status
  subresource split. kube-dst applies the patch to a copy and sends the result
  through the same update path as `PUT`, so patch and replace cannot drift apart.
- **A crash must happen where the process is, not where the scheduler is.**
  tower's `Buffer` hands the response future back to the caller, so the code
  that answers a request runs inside the controller's own task. Aborting that
  task "right after the response" is too late: it keeps running until its next
  real suspension point, which can be after the very step the crash was meant
  to interrupt. kube-dst instead never completes the request whose response the
  dead process must not see. The same trap makes in-process fakes of external
  services dangerous: one that completes without ever yielding hides every
  crash that could land during the call, so the example's fake scheduler waits
  a few virtual milliseconds per call, like the network round trip it replaces.
- **Refuse what you do not simulate.** Silently accepting a request the simulator
  does not model (a dry run, an unsupported selector, a patch type) produces a
  test that passes for the wrong reason. A clear error is a better simulator than a plausible lie.

## Prior art

- **Sieve** (OSDI 2022) tests Kubernetes controllers by perturbing what they
  observe, such as stale and missing states, against a real cluster, and found
  many bugs in production operators. kube-dst borrows the fault ideas and moves
  them in-process: no cluster, deterministic, a seed per run.
- **Acto** (SOSP 2023) explores operator behavior end to end by generating
  desired-state changes and checking the resulting system state.
- **Deterministic simulation testing**, as practiced by FoundationDB and others,
  is the overall approach: run the real code on a simulated world with one
  source of randomness, so any failure replays exactly.
- **Delta debugging** (Zeller and Hildebrandt, "Simplifying and Isolating
  Failure-Inducing Input", IEEE TSE 2002) is the shrinking algorithm.

