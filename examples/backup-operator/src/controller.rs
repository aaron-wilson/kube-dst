//! The reconcile loop.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use k8s_openapi::api::batch::v1::Job;
use kube::api::{ListParams, PostParams};
use kube::runtime::controller::{Action, Controller};
use kube::runtime::watcher;
use kube::{Api, Client, ResourceExt};

use crate::scheduler::{Scheduler, SchedulerError};
use crate::{Backup, BackupPhase, BackupStatus, PlantedBugs, jobs};

/// Held on every Backup so the operator can unregister it before it disappears.
pub const FINALIZER: &str = "backup.example.com/unregister";

const RETRY_AFTER: Duration = Duration::from_secs(1);

/// Why a reconcile failed; every failure is retried.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The API server rejected or failed a request.
    #[error(transparent)]
    Kube(#[from] kube::Error),
    /// The external scheduler failed.
    #[error(transparent)]
    Scheduler(#[from] SchedulerError),
    /// The Backup lacks a field the API server always sets.
    #[error("backup has no {0}")]
    Missing(&'static str),
}

struct Context {
    client: Client,
    scheduler: Arc<dyn Scheduler>,
    bugs: PlantedBugs,
}

/// Runs the operator until the client's connection ends.
pub async fn run(client: Client, scheduler: Arc<dyn Scheduler>) {
    run_with(client, scheduler, PlantedBugs::none()).await;
}

/// Runs the operator with some of its old bugs put back.
pub async fn run_with(client: Client, scheduler: Arc<dyn Scheduler>, bugs: PlantedBugs) {
    let backups: Api<Backup> = Api::all(client.clone());
    let owned_jobs: Api<Job> = Api::all(client.clone());
    let context = Arc::new(Context {
        client,
        scheduler,
        bugs,
    });
    Controller::new(backups, watcher::Config::default())
        .owns(owned_jobs, watcher::Config::default())
        .run(reconcile, retry, context)
        .for_each(|_| async {})
        .await;
}

fn retry(_: Arc<Backup>, _: &Error, _: Arc<Context>) -> Action {
    Action::requeue(RETRY_AFTER)
}

async fn reconcile(backup: Arc<Backup>, ctx: Arc<Context>) -> Result<Action, Error> {
    let namespace = backup.namespace().ok_or(Error::Missing("namespace"))?;
    let name = backup.name_any();
    let backups: Api<Backup> = Api::namespaced(ctx.client.clone(), &namespace);
    let registration = format!("{namespace}/{name}");
    let params = PostParams::default();

    if backup.metadata.deletion_timestamp.is_some() {
        return release(&backup, &backups, &ctx, &registration).await;
    }
    if !backup.finalizers().iter().any(|f| f == FINALIZER) {
        let mut held = (*backup).clone();
        held.finalizers_mut().push(FINALIZER.to_owned());
        backups.replace(&name, &params, &held).await?;
        return Ok(Action::await_change());
    }
    ctx.scheduler
        .register(&registration, &backup.spec.schedule)
        .await?;

    let job_api: Api<Job> = Api::namespaced(ctx.client.clone(), &namespace);
    let phase = match current_job(&backup, &job_api, ctx.bugs.duplicate_job).await? {
        Some(job) if jobs::succeeded(&job) => BackupPhase::Done,
        Some(_) => BackupPhase::Running,
        None => {
            let job = jobs::for_backup(&backup, ctx.bugs.duplicate_job);
            match job_api.create(&params, &job).await {
                Ok(_) => {}
                // Created by a run of this reconcile that did not live to
                // see the answer. Look again soon rather than guess its state.
                Err(kube::Error::Api(status)) if status.code == 409 => {
                    return Ok(Action::requeue(RETRY_AFTER));
                }
                Err(error) => return Err(error.into()),
            }
            BackupPhase::Running
        }
    };

    if backup.status.as_ref().and_then(|s| s.phase) != Some(phase) {
        let mut observed = (*backup).clone();
        observed.status = Some(BackupStatus { phase: Some(phase) });
        backups.replace_status(&name, &params, &observed).await?;
    }
    Ok(Action::await_change())
}

/// The Backup's Job. The fixed operator reads it by its fixed name with a
/// consistent read. The planted duplicate-Job variant lists Jobs with
/// `match_any`, which lets the API server answer from its cache to save load,
/// and the answer may be stale.
async fn current_job(
    backup: &Backup,
    job_api: &Api<Job>,
    from_cache: bool,
) -> Result<Option<Job>, Error> {
    if !from_cache {
        return Ok(job_api.get_opt(&jobs::name_for(backup)).await?);
    }
    let lookup = ListParams::default()
        .labels(&jobs::selector(backup))
        .match_any();
    let listed = job_api.list(&lookup).await?;
    Ok(jobs::owned_by(backup, &listed.items)
        .into_iter()
        .next()
        .cloned())
}

/// Lets a deleted Backup go: drop the finalizer and the scheduler registration.
async fn release(
    backup: &Backup,
    backups: &Api<Backup>,
    ctx: &Context,
    registration: &str,
) -> Result<Action, Error> {
    if !backup.finalizers().iter().any(|f| f == FINALIZER) {
        return Ok(Action::await_change());
    }
    // Unregister first: it is idempotent, so a crash before the finalizer is
    // dropped just means doing it again. Dropping the finalizer first (the
    // planted bug) lets the Backup vanish before the registration does.
    if !ctx.bugs.leaked_registration {
        ctx.scheduler.unregister(registration).await?;
    }
    let mut released = backup.clone();
    released.finalizers_mut().retain(|f| f != FINALIZER);
    backups
        .replace(&backup.name_any(), &PostParams::default(), &released)
        .await?;
    if ctx.bugs.leaked_registration {
        ctx.scheduler.unregister(registration).await?;
    }
    Ok(Action::await_change())
}
