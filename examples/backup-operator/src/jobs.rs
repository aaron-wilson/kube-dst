//! The Job a Backup runs as.

use k8s_openapi::api::batch::v1::{Job, JobSpec};
use k8s_openapi::api::core::v1::{Container, PodSpec, PodTemplateSpec};
use kube::api::ObjectMeta;
use kube::{Resource, ResourceExt};

use crate::Backup;

/// Label every Job carries with the name of the Backup it runs, so the
/// operator can list a Backup's Jobs without reading every Job in the namespace.
pub const BACKUP_LABEL: &str = "backup.example.com/backup";

/// The label selector matching `backup`'s Jobs.
pub(crate) fn selector(backup: &Backup) -> String {
    format!("{BACKUP_LABEL}={}", backup.name_any())
}

/// The Jobs in `jobs` that `backup` owns.
pub fn owned_by<'a>(backup: &Backup, jobs: &'a [Job]) -> Vec<&'a Job> {
    let uid = backup.metadata.uid.as_deref();
    jobs.iter()
        .filter(|job| {
            job.owner_references()
                .iter()
                .any(|owner| Some(owner.uid.as_str()) == uid)
        })
        .collect()
}

/// Whether the Job has finished successfully.
pub(crate) fn succeeded(job: &Job) -> bool {
    job.status
        .as_ref()
        .and_then(|status| status.succeeded)
        .is_some_and(|pods| pods > 0)
}

/// A new Job for `backup`, owned by it so deleting the Backup removes the Job.
pub(crate) fn for_backup(backup: &Backup) -> Job {
    let container = Container {
        name: "backup".to_owned(),
        image: Some("backup.example.com/runner:1".to_owned()),
        ..Container::default()
    };
    Job {
        metadata: ObjectMeta {
            // Deliberate bug: a generated name makes every create succeed, so
            // nothing stops a second Job when the list that preceded this create
            // was stale or the operator restarted in between. A fixed name such
            // as `{backup}-run` would turn the second create into a harmless
            // `409 AlreadyExists`.
            generate_name: Some(format!("{}-", backup.name_any())),
            namespace: backup.namespace(),
            labels: Some([(BACKUP_LABEL.to_owned(), backup.name_any())].into()),
            owner_references: backup.controller_owner_ref(&()).map(|owner| vec![owner]),
            ..ObjectMeta::default()
        },
        spec: Some(JobSpec {
            template: PodTemplateSpec {
                spec: Some(PodSpec {
                    containers: vec![container],
                    restart_policy: Some("Never".to_owned()),
                    ..PodSpec::default()
                }),
                ..PodTemplateSpec::default()
            },
            ..JobSpec::default()
        }),
        ..Job::default()
    }
}
