use std::collections::BTreeSet;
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
use crate::faults::{Decision, FaultLayer};
use crate::invariants::Checker;
use crate::trace::Trace;

/// Spreads actor seeds apart so neighbouring actors get unrelated streams.
const ACTOR_SEED_STRIDE: u64 = 0x9E37_79B9_7F4A_7C15;

/// The outcome of one run and the faults that fired in it.
pub(super) type Outcome = (Result<Report, Failure>, Vec<Decision>);

/// Runs `world` once from `seed`. With `keep`, only the fault decisions it
/// numbers may fire; every random draw is still made, so the rest of the run
/// is decided exactly as without it.
pub(super) fn run(world: &SimBuilder, seed: u64, keep: Option<BTreeSet<u64>>) -> Outcome {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build();
    match runtime {
        Ok(runtime) => runtime.block_on(simulate(world, seed, keep)),
        Err(error) => (
            Err(Failure::setup(
                seed,
                format!("the simulator starts: {error}"),
            )),
            Vec::new(),
        ),
    }
}

async fn simulate(world: &SimBuilder, seed: u64, keep: Option<BTreeSet<u64>>) -> Outcome {
    // kube-runtime's retry backoff (the `backon` crate) draws jitter from this
    // thread's `fastrand` generator; seeding it makes the jitter part of the
    // replay.
    fastrand::seed(seed);
    // The paused clock starts a fraction of a millisecond off the timer
    // wheel's grid; one tick puts it on the grid, so timings do not depend on
    // how long the runtime took to start.
    tokio::time::sleep(Duration::from_millis(1)).await;

    let trace = Trace::new();
    let cluster = Cluster::new(seed);
    for (_, service) in &world.externals {
        service.reset();
    }
    let externals = Arc::new(world.externals.clone());
    let checker = Arc::new(Checker::new(world.always.clone(), externals, trace.clone()));
    cluster.observe(Arc::new(trace.clone()));
    let observer: Arc<dyn StoreObserver> = checker.clone();
    cluster.observe(observer);
    let faults = Arc::new(FaultLayer::new(world.faults.clone(), seed).keeping(keep));
    let server =
        ApiServer::new(cluster.clone(), world.registry.clone()).with_faults(Arc::clone(&faults));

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
            Arc::clone(&faults),
            trace.clone(),
        )));
    }

    tokio::select! {
        biased;
        () = checker.tripped() => {}
        () = tokio::time::sleep(world.duration) => {}
    }
    if checker.broken().is_none() {
        faults.calm_down();
        trace.record(json!({ "event": "faults off" }));
        if settle(world, &trace, &checker).await {
            trace.record(json!({ "event": "settled" }));
            cluster.read(|store| checker.settle(&world.eventually, store));
        } else {
            let quiet = world.quiet_for.as_secs_f64();
            let name = format!("the world settles (nothing happens for {quiet:.0}s)");
            cluster.read(|store| checker.settle(&[(name, Arc::new(|_: &_| false))], store));
        }
    }
    for task in &tasks {
        task.abort();
    }
    trace.record(json!({ "event": "end" }));

    let outcome = match checker.broken() {
        Some(broken) => Err(Failure {
            seed,
            invariant: broken.name,
            step: broken.step,
            at: Duration::from_millis(broken.t_ms),
            trace: trace.lines(),
            position: (1, 1),
            replay: None,
        }),
        None => Ok(Report {
            seed,
            trace: trace.lines(),
            cluster,
        }),
    };
    (outcome, faults.fired())
}

/// Waits until nothing has happened for `quiet_for`, or gives up after
/// `settle_within`. Returns whether the world settled.
async fn settle(world: &SimBuilder, trace: &Trace, checker: &Checker) -> bool {
    let quiet_ms = u64::try_from(world.quiet_for.as_millis()).unwrap_or(u64::MAX);
    let deadline = tokio::time::Instant::now() + world.settle_within;
    loop {
        let idle = trace.idle_ms();
        if idle >= quiet_ms {
            return true;
        }
        let wait = Duration::from_millis(quiet_ms - idle);
        if checker.broken().is_some() || tokio::time::Instant::now() + wait > deadline {
            return false;
        }
        tokio::time::sleep(wait).await;
    }
}

/// Like etcd's periodic compaction: every `every`, forget the history older
/// than the previous compaction point, so one period of history stays.
async fn compact_periodically(
    cluster: Cluster,
    every: Duration,
    faults: Arc<FaultLayer>,
    trace: Trace,
) {
    let mut keep_from = 0;
    loop {
        tokio::time::sleep(every).await;
        if faults.is_calm() {
            return;
        }
        cluster.with(|store, _| store.compact(keep_from));
        trace.record(json!({ "event": "compacted", "through": keep_from }));
        keep_from = cluster.read(|store| store.resource_version());
    }
}
