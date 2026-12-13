use std::sync::Arc;
use std::time::Duration;

use rand_chacha::ChaCha8Rng;
use rand_core::SeedableRng;
use serde_json::json;

use super::supervisor::{Supervised, supervise};
use super::{Failure, Report, SimBuilder};
use crate::actors::ActorContext;
use crate::api::ApiServer;
use crate::cluster::{Cluster, StoreObserver};
use crate::faults::FaultLayer;
use crate::invariants::Checker;
use crate::trace::Trace;

/// Spreads actor seeds apart so neighbouring actors get unrelated streams.
const ACTOR_SEED_STRIDE: u64 = 0x9E37_79B9_7F4A_7C15;

pub(super) fn run(world: &SimBuilder, seed: u64) -> Result<Report, Failure> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build();
    match runtime {
        Ok(runtime) => runtime.block_on(simulate(world, seed)),
        Err(error) => Err(Failure {
            seed,
            invariant: format!("the simulator starts: {error}"),
            step: 0,
            at: Duration::ZERO,
            trace: Vec::new(),
        }),
    }
}

async fn simulate(world: &SimBuilder, seed: u64) -> Result<Report, Failure> {
    // kube-runtime's retry backoff draws jitter from this thread's `fastrand`
    // generator; seeding it makes the jitter part of the replay.
    fastrand::seed(seed);
    // The paused clock starts a fraction of a millisecond off the timer
    // wheel's grid; one tick puts it on the grid, so timings do not depend on
    // how long the runtime took to start.
    tokio::time::sleep(Duration::from_millis(1)).await;

    let trace = Trace::new();
    let cluster = Cluster::new(seed);
    let checker = Arc::new(Checker::new(world.always.clone(), trace.clone()));
    cluster.observe(Arc::new(trace.clone()));
    let observer: Arc<dyn StoreObserver> = checker.clone();
    cluster.observe(observer);
    let faults = Arc::new(FaultLayer::new(world.faults.clone(), seed));
    let server = ApiServer::new(cluster.clone(), world.registry.clone()).with_faults(faults);

    let mut tasks = Vec::new();
    for (name, factory) in &world.controllers {
        let process = Supervised {
            name: name.clone(),
            factory: Arc::clone(factory),
            server: server.traced(trace.clone(), name),
            namespace: world.namespace.clone(),
            trace: trace.clone(),
            restart_after: world.faults.restart_after,
        };
        tasks.push(tokio::spawn(supervise(process)));
    }
    for (index, actor) in (1u64..).zip(&world.actors) {
        let ctx = ActorContext {
            cluster: cluster.clone(),
            rng: ChaCha8Rng::seed_from_u64(seed ^ index.wrapping_mul(ACTOR_SEED_STRIDE)),
            trace: trace.clone(),
            name: actor.name(),
        };
        tasks.push(tokio::spawn(actor.run(ctx)));
    }

    if let Some(every) = world.faults.compaction_period() {
        tasks.push(tokio::spawn(compact_periodically(
            cluster.clone(),
            every,
            trace.clone(),
        )));
    }

    tokio::select! {
        biased;
        () = checker.tripped() => {}
        () = tokio::time::sleep(world.duration) => {}
    }
    for task in &tasks {
        task.abort();
    }
    trace.record(json!({ "event": "end" }));

    match checker.broken() {
        Some(broken) => Err(Failure {
            seed,
            invariant: broken.name,
            step: broken.step,
            at: Duration::from_millis(broken.t_ms),
            trace: trace.lines(),
        }),
        None => Ok(Report {
            seed,
            trace: trace.lines(),
            cluster,
        }),
    }
}

/// Like etcd's periodic compaction: every `every`, forget the history older
/// than the previous compaction point, so one period of history stays.
async fn compact_periodically(cluster: Cluster, every: Duration, trace: Trace) {
    let mut keep_from = 0;
    loop {
        tokio::time::sleep(every).await;
        cluster.with(|store, _| store.compact(keep_from));
        trace.record(json!({ "event": "compacted", "through": keep_from }));
        keep_from = cluster.read(|store| store.resource_version());
    }
}
