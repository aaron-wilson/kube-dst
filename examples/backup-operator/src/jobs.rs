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

/// The one Job `backup` runs as. Being fixed, the name makes a second create
/// fail with `409 AlreadyExists` instead of making a second Job.
pub(crate) fn name_for(backup: &Backup) -> String {
    format!("{}-run", backup.name_any())
}

/// A new Job for `backup`, owned by it so deleting the Backup removes the Job.
/// With `generated_name` (the planted bug) the name is generated instead.
pub(crate) fn for_backup(backup: &Backup, generated_name: bool) -> Job {
    let (name, generate_name) = if generated_name {
        (None, Some(format!("{}-", backup.name_any())))
    } else {
        (Some(name_for(backup)), None)
    };
    let container = Container {
        name: "backup".to_owned(),
        image: Some("backup.example.com/runner:1".to_owned()),
        ..Container::default()
    };
    Job {
        metadata: ObjectMeta {
            name,
            generate_name,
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
