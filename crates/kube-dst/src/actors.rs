//! Actors: scripted stand-ins for users, other controllers and the kubelet.
//! They act on ground truth directly, never through the simulated API, so
//! faults aimed at the controller never hit them.

use std::collections::BTreeSet;
use std::time::Duration;

use futures::future::BoxFuture;
use kube::Resource;
use rand_chacha::ChaCha8Rng;
use serde::Serialize;
use serde_json::{Value, json};

use crate::cluster::Cluster;
use crate::store::{Gvk, ObjectKey, StoreError};
use crate::trace::Trace;
use crate::world::gvk_of;

/// Something that acts on the cluster during a run. `run` is called once per
/// run, so one actor value can drive many seeds.
pub trait Actor: Send + Sync + 'static {
    /// A short name for the trace.
    fn name(&self) -> String;
    /// The actor's behavior for one run.
    fn run(&self, ctx: ActorContext) -> BoxFuture<'static, ()>;
}

/// What an actor gets: the cluster, its own seeded randomness, and the trace.
#[derive(Debug)]
pub struct ActorContext {
    /// The simulated cluster; write through [`Cluster::with`].
    pub cluster: Cluster,
    /// Randomness for this actor alone, derived from the run's seed.
    pub rng: ChaCha8Rng,
    pub(crate) trace: Trace,
    pub(crate) name: String,
}

impl ActorContext {
    /// Records an actor event in the trace.
    pub fn event(&self, event: &str, detail: &str) {
        self.trace
            .record(json!({ "actor": self.name, "event": event, "detail": detail }));
    }

    /// Creates `object` in ground truth, as a user with full rights would.
    pub fn create<K>(&self, object: &K) -> Result<Value, StoreError>
    where
        K: Resource<DynamicType = ()> + Serialize,
    {
        let body = serde_json::to_value(object)
            .map_err(|e| StoreError::BadRequest(format!("object does not serialize: {e}")))?;
        let namespace = object.meta().namespace.clone();
        self.cluster
            .with(|store, rng| store.create(&gvk_of::<K>(), namespace.as_deref(), body, rng))
    }
}

impl ActorContext {
    /// Deletes object `name` of type `K` from ground truth, as `kubectl delete`
    /// would: an object with finalizers is only marked for deletion.
    pub fn delete<K>(&self, namespace: Option<&str>, name: &str) -> Result<Value, StoreError>
    where
        K: Resource<DynamicType = ()>,
    {
        let key = ObjectKey::new(&gvk_of::<K>(), namespace, name);
        self.cluster.with(|store, _| store.delete(&key))
    }
}

/// An actor from a name and an async function, for one-off scripts.
pub fn from_fn<F>(name: &str, behavior: F) -> impl Actor + use<F>
where
    F: Fn(ActorContext) -> BoxFuture<'static, ()> + Send + Sync + 'static,
{
    FnActor {
        name: name.to_owned(),
        behavior,
    }
}

struct FnActor<F> {
    name: String,
    behavior: F,
}

impl<F> Actor for FnActor<F>
where
    F: Fn(ActorContext) -> BoxFuture<'static, ()> + Send + Sync + 'static,
{
    fn name(&self) -> String {
        self.name.clone()
    }

    fn run(&self, ctx: ActorContext) -> BoxFuture<'static, ()> {
        (self.behavior)(ctx)
    }
}

/// Creates `object` once, at the start of the run.
pub fn create<K>(object: K) -> impl Actor
where
    K: Resource<DynamicType = ()> + Serialize + Clone + Send + Sync + 'static,
{
    let name = format!("create-{}", object.meta().name.clone().unwrap_or_default());
    from_fn(&name, move |ctx| {
        let object = object.clone();
        Box::pin(async move {
            match ctx.create(&object) {
                Ok(_) => ctx.event("created", &gvk_of::<K>().kind),
                Err(error) => ctx.event("create failed", &error.to_string()),
            }
        })
    })
}

/// Deletes object `name` of type `K` once, after `delay`.
pub fn delete_after<K>(delay: Duration, namespace: Option<&str>, name: &str) -> impl Actor + use<K>
where
    K: Resource<DynamicType = ()> + Send + Sync + 'static,
{
    let (namespace, name) = (namespace.map(str::to_owned), name.to_owned());
    from_fn(&format!("delete-{name}"), move |ctx| {
        let (namespace, name) = (namespace.clone(), name.clone());
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            match ctx.delete::<K>(namespace.as_deref(), &name) {
                Ok(_) => ctx.event("deleted", &name),
                Err(error) => ctx.event("delete failed", &error.to_string()),
            }
        })
    })
}

/// A stand-in for the kubelet and the Job controller: every `period`, marks
/// each Job that already existed one period earlier as succeeded.
pub fn job_completer(period: Duration) -> impl Actor {
    from_fn("job-completer", move |ctx| {
        Box::pin(async move {
            let jobs = Gvk::new("batch", "v1", "Job");
            let mut seen: BTreeSet<ObjectKey> = BTreeSet::new();
            loop {
                tokio::time::sleep(period).await;
                let pending: Vec<ObjectKey> = ctx.cluster.read(|store| {
                    store
                        .list(&jobs, None)
                        .items
                        .iter()
                        .filter(|job| job["status"]["succeeded"].as_i64().unwrap_or(0) == 0)
                        .filter_map(|job| key_of(&jobs, job))
                        .collect()
                });
                for key in pending.iter().filter(|key| seen.contains(key)) {
                    let done =
                        json!({ "metadata": { "name": key.name }, "status": { "succeeded": 1 } });
                    if ctx
                        .cluster
                        .with(|store, _| store.replace_status(key, done))
                        .is_ok()
                    {
                        ctx.event("completed", &key.to_string());
                    }
                }
                seen = pending.into_iter().collect();
            }
        })
    })
}

fn key_of(gvk: &Gvk, obj: &Value) -> Option<ObjectKey> {
    let meta = &obj["metadata"];
    let name = meta["name"].as_str()?;
    Some(ObjectKey::new(gvk, meta["namespace"].as_str(), name))
}
