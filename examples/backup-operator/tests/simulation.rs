//! The operator under the simulator: each Backup gets one Job, is registered,
//! follows its Job to completion and is cleaned up when deleted; faults delay
//! it but do not break it; its two old bugs, put back on purpose, still surface
//! from the seeds that first exposed them; and a run replays exactly from its
//! seed.

// Shared helpers here are assertions; a panic is the failure report.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use backup_operator::{
    Backup, BackupPhase, BackupSpec, FINALIZER, FakeScheduler, PlantedBugs, owned_by, run_with,
};
use k8s_openapi::api::batch::v1::Job;
use kube::ResourceExt;
use kube_dst::{ExternalService, Faults, Sim, SimBuilder, World, actors};
use serde_json::Value;

/// Shows the fake scheduler's registrations to invariants.
struct SchedulerState(Arc<FakeScheduler>);

impl ExternalService for SchedulerState {
    fn state(&self) -> Value {
        serde_json::to_value(self.0.registrations()).unwrap_or_default()
    }

    fn reset(&self) {
        self.0.clear();
    }
}

fn backup(name: &str) -> Backup {
    let mut backup = Backup::new(
        name,
        BackupSpec {
            schedule: format!("{name} schedule"),
        },
    );
    backup.metadata.namespace = Some("default".to_owned());
    backup
}

fn registrations(world: &World<'_>) -> Vec<String> {
    let state = world.external("scheduler").unwrap_or_default();
    state
        .as_object()
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default()
}

fn at_most_one_job_per_backup(world: &World<'_>) -> bool {
    let jobs = world.list::<Job>();
    world
        .list::<Backup>()
        .iter()
        .all(|b| owned_by(b, &jobs).len() <= 1)
}

fn no_registration_outlives_its_backup(world: &World<'_>) -> bool {
    let backups: Vec<String> = world
        .list::<Backup>()
        .iter()
        .map(|b| format!("{}/{}", b.namespace().unwrap_or_default(), b.name_any()))
        .collect();
    registrations(world).iter().all(|r| backups.contains(r))
}

fn every_backup_is_registered_and_done(world: &World<'_>) -> bool {
    let registered = registrations(world);
    world.list::<Backup>().iter().all(|b| {
        let key = format!("{}/{}", b.namespace().unwrap_or_default(), b.name_any());
        let phase = b.status.as_ref().and_then(|s| s.phase);
        registered.contains(&key) && phase == Some(BackupPhase::Done)
    })
}

fn world(scheduler: &Arc<FakeScheduler>, backups: &[&str]) -> SimBuilder {
    world_with(PlantedBugs::none(), scheduler, backups)
}

fn world_with(bugs: PlantedBugs, scheduler: &Arc<FakeScheduler>, backups: &[&str]) -> SimBuilder {
    let controller_scheduler = Arc::clone(scheduler);
    let mut sim = Sim::builder()
        .crd::<Backup>()
        .resource_with_status::<Job>()
        .controller("backup", move |client| {
            run_with(client, controller_scheduler.clone(), bugs)
        })
        .external("scheduler", Arc::new(SchedulerState(Arc::clone(scheduler))))
        .actor(actors::job_completer(Duration::from_secs(2)))
        .always("at most one Job per Backup", at_most_one_job_per_backup)
        .eventually(
            "no registration outlives its Backup",
            no_registration_outlives_its_backup,
        )
        .eventually(
            "every Backup is registered and done",
            every_backup_is_registered_and_done,
        )
        .run_for(Duration::from_secs(60));
    for name in backups {
        sim = sim.actor(actors::create(backup(name)));
    }
    sim
}

fn deleted_after_20s(sim: SimBuilder) -> SimBuilder {
    sim.actor(actors::delete_after::<Backup>(
        Duration::from_secs(20),
        Some("default"),
        "nightly",
    ))
}

#[test]
fn a_backup_gets_one_job_is_registered_and_completes() {
    let scheduler = Arc::new(FakeScheduler::default());
    let report = world(&scheduler, &["nightly"]).run();
    report.inspect(|world| {
        let nightly = world.get::<Backup>(Some("default"), "nightly").unwrap();
        assert!(nightly.finalizers().iter().any(|f| f == FINALIZER));
        assert_eq!(owned_by(&nightly, &world.list::<Job>()).len(), 1);
    });
    let registered = scheduler.registrations();
    assert_eq!(
        registered.get("default/nightly").map(String::as_str),
        Some("nightly schedule")
    );
}

#[test]
fn each_backup_gets_its_own_job_and_registration() {
    let scheduler = Arc::new(FakeScheduler::default());
    let report = world(&scheduler, &["nightly", "weekly"]).run();
    report.inspect(|world| assert_eq!(world.list::<Job>().len(), 2));
    assert_eq!(scheduler.registrations().len(), 2);
}

#[test]
fn a_deleted_backup_is_unregistered_and_its_job_collected() {
    let scheduler = Arc::new(FakeScheduler::default());
    let report = deleted_after_20s(world(&scheduler, &["nightly"])).run();
    report.inspect(|world| {
        assert!(world.list::<Backup>().is_empty());
        assert!(world.list::<Job>().is_empty(), "owned Jobs are collected");
    });
    assert!(scheduler.registrations().is_empty());
}

/// Injected conflicts, throttling and server errors only delay the operator:
/// once they stop, every invariant holds.
#[test]
fn injected_write_errors_are_retried_through() {
    let faults = Faults::default()
        .latency(Duration::from_millis(1), Duration::from_millis(50))
        .conflicts(0.1)
        .throttling(0.05)
        .server_errors(0.05);
    let mut injected = 0;
    for seed in 0..20 {
        let scheduler = Arc::new(FakeScheduler::default());
        let report = world(&scheduler, &["nightly", "weekly"])
            .faults(faults.clone())
            .seed(seed)
            .run();
        injected += report
            .trace
            .iter()
            .filter(|l| l.contains("\"fault\""))
            .count();
    }
    assert!(injected > 20, "only {injected} faults injected");
}

/// A short sweep under write faults that the operator handles correctly.
#[test]
fn a_short_sweep_under_write_faults_passes() {
    let scheduler = Arc::new(FakeScheduler::default());
    let faults = Faults::default().conflicts(0.1).server_errors(0.05);
    deleted_after_20s(world(&scheduler, &["nightly"]))
        .faults(faults)
        .seeds(0..30)
        .run();
}

/// A sweep stops at the first failing seed and says how to replay it.
#[test]
fn a_failing_sweep_reports_the_seed_the_replay_command_and_the_trace() {
    let scheduler = Arc::new(FakeScheduler::default());
    let failure = world_with(DUPLICATE_JOB, &scheduler, &["nightly"])
        .faults(stale_world_faults())
        .seeds(0..100)
        .try_run()
        .unwrap_err();
    // Under `KUBE_DST_SEED=0x2` the sweep is that one seed.
    let replaying = std::env::var_os("KUBE_DST_SEED").is_some();
    let (n, total) = if replaying { (1, 1) } else { (3, 100) };
    assert_eq!((failure.seed, failure.position), (0x2, (n, total)));
    let report = failure.to_string();
    let first_line =
        format!("FAIL seed=0x2 ({n}/{total}): \"at most one Job per Backup\" violated at step 5");
    assert!(report.starts_with(&first_line), "{report}");
    assert!(report.contains(
        "replay:  KUBE_DST_SEED=0x2 cargo test a_failing_sweep_reports_the_seed_the_replay_command_and_the_trace"
    ));
    let saved = failure
        .replay
        .as_ref()
        .and_then(|r| r.trace_file.clone())
        .unwrap();
    assert!(
        saved.ends_with("kube-dst/0x2.trace.jsonl"),
        "{}",
        saved.display()
    );
    assert!(report.contains("\n  shrunk to 2 of 3 faults:"), "{report}");
    let lines = std::fs::read_to_string(&saved).unwrap();
    assert_eq!(lines.lines().count(), failure.trace.len());
}

const DUPLICATE_JOB: PlantedBugs = PlantedBugs {
    duplicate_job: true,
    ..PlantedBugs::none()
};

const LEAKED_REGISTRATION: PlantedBugs = PlantedBugs {
    leaked_registration: true,
    ..PlantedBugs::none()
};

/// The fixed operator survives every seed that once exposed the duplicate Job.
#[test]
fn the_fixed_operator_never_duplicates_a_job_under_stale_reads() {
    let scheduler = Arc::new(FakeScheduler::default());
    world(&scheduler, &["nightly", "weekly"])
        .faults(stale_world_faults())
        .seeds(0..100)
        .run();
}

/// The fixed operator survives every seed that once leaked a registration.
#[test]
fn the_fixed_operator_never_leaks_a_registration_across_crashes() {
    let scheduler = Arc::new(FakeScheduler::default());
    deleted_after_20s(world(&scheduler, &["nightly"]))
        .faults(Faults::default().crash_restarts(0.05))
        .seeds(0..100)
        .run();
}

/// Every fault at once, on the fixed operator.
#[test]
fn the_fixed_operator_survives_every_fault_at_once() {
    let scheduler = Arc::new(FakeScheduler::default());
    let everything = stale_world_faults()
        .latency(Duration::from_millis(1), Duration::from_millis(50))
        .conflicts(0.05)
        .throttling(0.02)
        .server_errors(0.02)
        .crash_restarts(0.02);
    deleted_after_20s(world(&scheduler, &["nightly", "weekly"]))
        .faults(everything)
        .seeds(0..100)
        .run();
}

/// The planted duplicate-Job bug: under stale reads and watch faults, a
/// reconcile that reads its Jobs from a stale cache creates a second one. Seed
/// 0x2 is the first seed that shows it.
#[test]
fn stale_reads_expose_the_planted_duplicate_job_bug() {
    let scheduler = Arc::new(FakeScheduler::default());
    let failure = world_with(DUPLICATE_JOB, &scheduler, &["nightly"])
        .faults(stale_world_faults())
        .seed(0x2)
        .try_run()
        .unwrap_err();
    assert_eq!(failure.invariant, "at most one Job per Backup");
    assert_eq!(failure.step, 5);
    // Of the faults that fired, these two are enough on their own: the dropped
    // Backup watch that makes the reconcile retry, and its stale Job list.
    let shrunk = shrunk_faults(&failure);
    assert_eq!(shrunk.len(), 2, "{shrunk:?}");
    assert!(shrunk[0].contains("watch of Backup dropped"), "{shrunk:?}");
    assert!(shrunk[1].contains("stale read at rv 0"), "{shrunk:?}");
    assert!(shrunk[1].contains("/jobs"), "{shrunk:?}");
    assert!(
        failure
            .trace
            .iter()
            .any(|l| l.contains("stale read at rv 0") && l.contains("/jobs?")),
        "the second create follows a stale Job list"
    );
}

/// The planted leaked-registration bug: the operator drops its finalizer
/// before unregistering, so a crash between the two loses the registration
/// for good. Seed 0x1 is the first seed that shows it.
#[test]
fn a_crash_while_releasing_exposes_the_planted_leaked_registration() {
    let scheduler = Arc::new(FakeScheduler::default());
    let failure = deleted_after_20s(world_with(LEAKED_REGISTRATION, &scheduler, &["nightly"]))
        .faults(Faults::default().crash_restarts(0.05))
        .seed(0x1)
        .try_run()
        .unwrap_err();
    assert_eq!(failure.invariant, "no registration outlives its Backup");
    // The one crash that matters is the one right after dropping the finalizer.
    let shrunk = shrunk_faults(&failure);
    assert_eq!(shrunk.len(), 1, "{shrunk:?}");
    assert!(
        shrunk[0].contains("crash after PUT /apis/backup.example.com"),
        "{shrunk:?}"
    );
    let crash = failure
        .trace
        .iter()
        .position(|l| l.contains("crash before the response was seen"))
        .unwrap();
    assert!(failure.trace[crash - 1].contains("PUT /apis/backup.example.com"));
}

fn shrunk_faults(failure: &kube_dst::Failure) -> Vec<String> {
    failure
        .replay
        .as_ref()
        .and_then(|r| r.shrunk.clone())
        .unwrap_or_default()
}

fn stale_world_faults() -> Faults {
    Faults::default()
        .stale_reads(0.3)
        .watch_drops(0.05)
        .watch_delays(0.1, Duration::from_millis(500))
        .compaction(Duration::from_secs(10))
}

/// A run must replay exactly from its seed. Repeated, because nondeterminism
/// from a dependency shows up in only some fraction of runs.
#[test]
fn the_same_seed_replays_the_identical_trace() {
    for backups in [&["nightly"][..], &["nightly", "weekly"]] {
        let trace = |seed| {
            let scheduler = Arc::new(FakeScheduler::default());
            world(&scheduler, backups)
                .faults(stale_world_faults().crash_restarts(0.02))
                .seed(seed)
                .try_run()
                .map_or_else(|failure| failure.trace, |report| report.trace)
        };
        let first = trace(7);
        assert!(first.len() > 10);
        for _ in 0..10 {
            assert_eq!(trace(7), first, "{backups:?}");
        }
    }
}
