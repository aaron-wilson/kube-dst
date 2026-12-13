//! The operator against the simulated API server, with no faults: one Backup
//! gets one Job, is registered, and follows its Job to completion.
//!
//! Deleting a Backup is not exercised here: the simulator does not yet hold a
//! deleted object back while it has finalizers.

// Shared helpers here are assertions; a panic is the failure report.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::time::Duration;

use backup_operator::{Backup, BackupPhase, BackupSpec, FINALIZER, FakeScheduler, owned_by, run};
use k8s_openapi::api::batch::v1::{Job, JobStatus};
use kube::api::{ListParams, PostParams};
use kube::{Api, ResourceExt};
use kube_dst::{ApiServer, Cluster, Registry};

const NS: &str = "default";

fn server() -> ApiServer {
    let mut registry = Registry::new();
    registry.register_crd::<Backup>();
    registry.register_with_status::<Job>();
    ApiServer::new(Cluster::new(1), registry)
}

/// Polls in virtual time until the Backup reaches `phase`.
async fn reaches(backups: &Api<Backup>, name: &str, phase: BackupPhase) -> Backup {
    for _ in 0..600 {
        let backup = backups.get(name).await.unwrap();
        if backup.status.as_ref().and_then(|s| s.phase) == Some(phase) {
            return backup;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{name} never reached {phase:?}");
}

async fn jobs_of(jobs: &Api<Job>, backup: &Backup) -> Vec<Job> {
    let listed = jobs.list(&ListParams::default()).await.unwrap().items;
    owned_by(backup, &listed).into_iter().cloned().collect()
}

#[tokio::test(start_paused = true)]
async fn a_backup_gets_one_job_is_registered_and_completes() {
    let server = server();
    let scheduler = Arc::new(FakeScheduler::default());
    let operator = tokio::spawn(run(server.client(NS), scheduler.clone()));
    let backups: Api<Backup> = Api::namespaced(server.client(NS), NS);
    let jobs: Api<Job> = Api::namespaced(server.client(NS), NS);
    let params = PostParams::default();

    let spec = BackupSpec {
        schedule: "0 3 * * *".to_owned(),
    };
    backups
        .create(&params, &Backup::new("nightly", spec))
        .await
        .unwrap();

    let running = reaches(&backups, "nightly", BackupPhase::Running).await;
    assert!(running.finalizers().iter().any(|f| f == FINALIZER));
    let registered = scheduler.registrations();
    assert_eq!(
        registered.get("default/nightly").map(String::as_str),
        Some("0 3 * * *")
    );
    let owned = jobs_of(&jobs, &running).await;
    assert_eq!(owned.len(), 1);
    assert!(owned[0].name_any().starts_with("nightly-"));

    // Stand in for the kubelet: report the Job's pod as succeeded.
    let mut finished = owned[0].clone();
    finished.status = Some(JobStatus {
        succeeded: Some(1),
        ..JobStatus::default()
    });
    jobs.replace_status(&finished.name_any(), &params, &finished)
        .await
        .unwrap();

    let done = reaches(&backups, "nightly", BackupPhase::Done).await;
    assert_eq!(jobs_of(&jobs, &done).await.len(), 1);
    operator.abort();
}

#[tokio::test(start_paused = true)]
async fn each_backup_gets_its_own_job_and_registration() {
    let server = server();
    let scheduler = Arc::new(FakeScheduler::default());
    let operator = tokio::spawn(run(server.client(NS), scheduler.clone()));
    let backups: Api<Backup> = Api::namespaced(server.client(NS), NS);
    let jobs: Api<Job> = Api::namespaced(server.client(NS), NS);

    for name in ["nightly", "weekly"] {
        let spec = BackupSpec {
            schedule: format!("{name} schedule"),
        };
        let backup = Backup::new(name, spec);
        backups
            .create(&PostParams::default(), &backup)
            .await
            .unwrap();
    }
    for name in ["nightly", "weekly"] {
        let running = reaches(&backups, name, BackupPhase::Running).await;
        assert_eq!(jobs_of(&jobs, &running).await.len(), 1, "{name}");
    }
    assert_eq!(scheduler.registrations().len(), 2);
    assert_eq!(
        jobs.list(&ListParams::default()).await.unwrap().items.len(),
        2
    );
    operator.abort();
}
