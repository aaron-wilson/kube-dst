use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use crate::cluster::Cluster;
use crate::world::World;

/// A run in which every invariant held.
#[derive(Debug, Clone)]
pub struct Report {
    /// The seed the run used.
    pub seed: u64,
    /// Every request, store change and actor event, as JSON lines.
    pub trace: Vec<String>,
    pub(crate) cluster: Cluster,
}

impl Report {
    /// Looks at the cluster as the run left it.
    pub fn inspect<R>(&self, f: impl FnOnce(&World<'_>) -> R) -> R {
        self.cluster.read(|store| f(&World::new(store)))
    }
}

/// A run in which an invariant failed, with what is needed to replay it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    /// The seed that reproduces the failure.
    pub seed: u64,
    /// The invariant's name, as given to the builder.
    pub invariant: String,
    /// The store's resourceVersion right after the change that broke it.
    pub step: u64,
    /// Virtual time of the violation since the run started.
    pub at: Duration,
    /// Everything that happened up to the end of the run, as JSON lines.
    pub trace: Vec<String>,
    /// Which seed of the sweep failed, counting from 1, and how many there were.
    pub position: (u64, u64),
    /// How to replay the failure, once the sweep has filled it in.
    pub replay: Option<Box<Replay>>,
}

/// What a person needs to replay a failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Replay {
    /// The test that ran the sweep, when it ran under the test harness.
    pub test: Option<String>,
    /// Where the trace was saved, if it could be.
    pub trace_file: Option<PathBuf>,
    /// How many faults fired in the failing run.
    pub faults_fired: usize,
    /// The fewest of those faults that still break the same invariant on
    /// their own, each as `#index what`; `None` if not shrunk.
    pub shrunk: Option<Vec<String>>,
}

impl fmt::Display for Failure {
    /// The first line says what broke; the next say how to replay it and
    /// where the trace is.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (n, total) = self.position;
        write!(
            f,
            "FAIL seed={:#x} ({n}/{total}): \"{}\" violated at step {} (virtual t={:.1}s)",
            self.seed,
            self.invariant,
            self.step,
            self.at.as_secs_f64()
        )?;
        let replay = self.replay.as_deref();
        // Outside the test harness there is no test name to narrow the run to.
        let test = replay
            .and_then(|r| r.test.as_deref())
            .map(|test| format!(" {test}"))
            .unwrap_or_default();
        write!(
            f,
            "\n  replay:  KUBE_DST_SEED={:#x} cargo test{test}",
            self.seed
        )?;
        match replay.and_then(|r| r.trace_file.as_ref()) {
            Some(path) => write!(f, "\n  trace:   {}", path.display())?,
            None => write!(
                f,
                "\n  trace:   (not saved; {} lines in the report)",
                self.trace.len()
            )?,
        }
        if let Some(replay) = replay
            && let Some(shrunk) = &replay.shrunk
        {
            let (kept, of) = (shrunk.len(), replay.faults_fired);
            write!(f, "\n  shrunk to {kept} of {of} faults:")?;
            for fault in shrunk {
                write!(f, "\n    {fault}")?;
            }
        }
        Ok(())
    }
}

impl Failure {
    /// A failure to even start, which no seed can fix.
    pub(crate) fn setup(seed: u64, problem: String) -> Self {
        Self {
            seed,
            invariant: problem,
            step: 0,
            at: Duration::ZERO,
            trace: Vec::new(),
            position: (1, 1),
            replay: None,
        }
    }
}
