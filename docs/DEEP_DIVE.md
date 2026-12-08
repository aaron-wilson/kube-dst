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
   `DELETE` on a name is a delete.
3. **Apply to ground truth.** The store holds every object as JSON keyed by
   group/version/kind, namespace and name in ordered maps. It assigns `uid`,
   `resourceVersion` and `generateName` suffixes, and enforces the same
   optimistic-concurrency rules a real API server does.
4. **Answer like Kubernetes.** Success returns the stored object (`201` on
   create, `200` otherwise). Failure returns a `Status` object with the real
   code and reason — `404 NotFound`, `409 AlreadyExists`, `409 Conflict`,
   `400 BadRequest`, `422 Invalid` — so client-side error handling such as
   "retry on conflict" or "ignore already-exists" is exercised for real.

### One semantics spec, many servers

API-server behavior is checked by a conformance spec: plain async functions that
take any `kube::Client` and assert on observable behavior (create, read, list,
replace with a stale version, delete, naming, custom resources, cluster-scoped
kinds). The simulator must pass the same functions a real cluster passes, which
keeps "the simulator says so" honest.

## Determinism

A failure is only useful if it replays. The rules that make that true:

- **Ordered state.** Objects live in `BTreeMap`s, so lists come back in the same
  order every run. JSON objects use `serde_json`'s default map, which is also
  ordered.
- **Seeded randomness only.** Every server-side random choice (`generateName`
  suffixes, `uid`s) draws from a ChaCha8 RNG seeded from the run's seed. No OS
  randomness, no wall-clock time.
- **Same seed, same names.** Two clusters built from the same seed hand out the
  same generated names in the same order, which is what lets a trace from one run
  line up with its replay.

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
| `creationTimestamp` | ✗ | Not set yet. |
| Multiple stored versions per kind | ✗ | One version per kind; no conversion. |
| Watch, patch, `/status`, selectors | ✗ | Not served yet: `405 MethodNotAllowed` or `404 NotFound`. |
| Admission webhooks, RBAC, schema validation | ✗ | Out of scope. |

## Traps

- **`/api/v1/namespaces/{name}` is not a namespaced path.** It addresses the
  `Namespace` object itself (and `.../status`, `.../finalize` its subresources),
  while `/api/v1/namespaces/{ns}/configmaps` is a namespaced collection. A router
  that treats every `namespaces/` prefix as "namespaced" misroutes both.
- **Never pick a Kubernetes version in a library.** `k8s-openapi` needs exactly
  one version feature enabled across the whole build. A library that enables one
  collides with the application's choice; enable it only in dev-dependencies.
- **Refuse what you do not simulate.** Silently accepting a request the simulator
  does not model (a dry run, a patch type) produces a test that passes for the
  wrong reason. A clear error is a better simulator than a plausible lie.
