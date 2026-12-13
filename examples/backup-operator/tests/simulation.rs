//! The operator under the simulator with no faults: each Backup gets one Job,
//! is registered, and follows its Job to completion; and a run replays exactly
//! from its seed.
//!

// Shared helpers here are assertions; a panic is the failure report.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use backup_operator::{Backup, BackupPhase, BackupSpec, FINALIZER, FakeScheduler, owned_by, run};
use k8s_openapi::api::batch::v1::Job;
use kube::ResourceExt;
use kube_dst::{Faults, Sim, SimBuilder, World, actors};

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

fn at_most_one_job_per_backup(world: &World<'_>) -> bool {
    let jobs = world.list::<Job>();
    world
        .list::<Backup>()
        .iter()
        .all(|b| owned_by(b, &jobs).len() <= 1)
}

fn world(scheduler: &Arc<FakeScheduler>, backups: &[&str]) -> SimBuilder {
    let scheduler = Arc::clone(scheduler);
    let mut sim = Sim::builder()
        .crd::<Backup>()
        .resource_with_status::<Job>()
        .controller("backup", move |client| run(client, scheduler.clone()))
        .actor(actors::job_completer(Duration::from_secs(2)))
        .always("at most one Job per Backup", at_most_one_job_per_backup)
        .run_for(Duration::from_secs(60));
    for name in backups {
        sim = sim.actor(actors::create(backup(name)));
    }
    sim
}

#[test]
fn a_backup_gets_one_job_is_registered_and_completes() {
    let scheduler = Arc::new(FakeScheduler::default());
    let report = world(&scheduler, &["nightly"]).run();
    report.inspect(|world| {
        let nightly = world.get::<Backup>(Some("default"), "nightly").unwrap();
        let phase = nightly.status.as_ref().and_then(|s| s.phase);
        assert_eq!(phase, Some(BackupPhase::Done));
        assert!(nightly.finalizers().iter().any(|f| f == FINALIZER));
        let jobs = world.list::<Job>();
        assert_eq!(owned_by(&nightly, &jobs).len(), 1);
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
    report.inspect(|world| {
        assert_eq!(world.list::<Job>().len(), 2);
        for backup in world.list::<Backup>() {
            let phase = backup.status.as_ref().and_then(|s| s.phase);
            assert_eq!(phase, Some(BackupPhase::Done), "{}", backup.name_any());
        }
    });
    assert_eq!(scheduler.registrations().len(), 2);
}

#[test]
fn a_deleted_backup_is_unregistered_and_its_job_collected() {
    let scheduler = Arc::new(FakeScheduler::default());
    let report = world(&scheduler, &["nightly"])
        .actor(actors::delete_after::<Backup>(
            Duration::from_secs(20),
            Some("default"),
            "nightly",
        ))
        .run();
    report.inspect(|world| {
        assert!(world.list::<Backup>().is_empty());
        assert!(world.list::<Job>().is_empty(), "owned Jobs are collected");
    });
    assert!(scheduler.registrations().is_empty());
}

/// Injected conflicts, throttling and server errors only delay the operator:
/// it retries, and every Backup still gets exactly one Job and completes.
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
        report.inspect(|world| {
            for backup in world.list::<Backup>() {
                let phase = backup.status.as_ref().and_then(|s| s.phase);
                assert_eq!(phase, Some(BackupPhase::Done), "seed {seed}");
            }
        });
    }
    assert!(injected > 20, "only {injected} faults injected");
}

/// The planted duplicate-Job bug: under stale reads and watch faults, a
/// reconcile that reads its Jobs from a stale cache creates a second one. Seed
/// 0x2 is the first seed that shows it.
#[test]
fn stale_reads_expose_the_planted_duplicate_job_bug() {
    let scheduler = Arc::new(FakeScheduler::default());
    let failure = world(&scheduler, &["nightly"])
        .faults(stale_world_faults())
        .seed(0x2)
        .try_run()
        .unwrap_err();
    assert_eq!(failure.invariant, "at most one Job per Backup");
    assert_eq!(failure.step, 5);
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
    let report = world(&scheduler, &["nightly"])
        .actor(actors::delete_after::<Backup>(
            Duration::from_secs(20),
            Some("default"),
            "nightly",
        ))
        .faults(Faults::default().crash_restarts(0.05))
        .seed(0x1)
        .run();
    assert!(report.inspect(|world| world.list::<Backup>().is_empty()));
    assert!(
        scheduler.registrations().contains_key("default/nightly"),
        "the registration outlived its Backup"
    );
    let crash = report
        .trace
        .iter()
        .position(|l| l.contains("crash before the response was seen"))
        .unwrap();
    assert!(report.trace[crash - 1].contains("PUT /apis/backup.example.com"));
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
            world(&scheduler, backups).seed(seed).run().trace
        };
        let first = trace(7);
        assert!(first.len() > 10);
        for _ in 0..10 {
            assert_eq!(trace(7), first, "{backups:?}");
        }
    }
}
