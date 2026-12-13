//! Runs one controller, killing and restarting it when a crash is drawn.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde_json::json;
use tokio::sync::Notify;

use super::Factory;
use crate::api::ApiServer;
use crate::trace::Trace;

/// Tripped by the API server when a crash is drawn for one controller process.
#[derive(Debug, Default)]
pub(crate) struct CrashSwitch {
    tripped: AtomicBool,
    alarm: Notify,
}

impl CrashSwitch {
    pub(crate) fn trip(&self) {
        if !self.tripped.swap(true, Ordering::AcqRel) {
            self.alarm.notify_waiters();
        }
    }

    async fn tripped(&self) {
        loop {
            let alarm = self.alarm.notified();
            if self.tripped.load(Ordering::Acquire) {
                return;
            }
            alarm.await;
        }
    }
}

/// One controller under test, as a process that may die.
pub(super) struct Supervised {
    pub(super) name: String,
    pub(super) factory: Factory,
    pub(super) server: ApiServer,
    pub(super) namespace: String,
    pub(super) trace: Trace,
    pub(super) restart_after: Duration,
}

/// Starts the controller with a fresh client, and every time a crash is drawn
/// aborts it at its next await point and starts it again from its factory: a
/// new process with empty caches. Requests it already sent may still land.
pub(super) async fn supervise(process: Supervised) {
    for incarnation in 1u32.. {
        let switch = Arc::new(CrashSwitch::default());
        let client = process
            .server
            .crashable(Arc::clone(&switch))
            .client(&process.namespace);
        let mut running = tokio::spawn((process.factory)(client));
        tokio::select! {
            biased;
            () = switch.tripped() => {}
            _ = &mut running => return,
        }
        running.abort();
        let name = &process.name;
        process
            .trace
            .record(json!({ "client": name, "event": "crashed", "incarnation": incarnation }));
        tokio::time::sleep(process.restart_after).await;
        process
            .trace
            .record(json!({ "client": name, "event": "restarted" }));
    }
}
