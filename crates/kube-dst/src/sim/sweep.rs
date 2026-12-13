//! Running a world over many seeds, and saving what a failure needs to replay.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use super::{Failure, Replay, Report, SimBuilder, run, shrink};
use crate::config::Config;

/// Runs every seed of the world's range, or only `KUBE_DST_SEED` when set,
/// stopping at the first failure. Returns the last seed's report.
pub(super) fn sweep(world: &SimBuilder) -> Result<Report, Failure> {
    let config = Config::load().map_err(|problem| Failure::setup(world.seeds.start, problem))?;
    let seeds = match config.seed {
        Some(seed) => seed..seed.saturating_add(1),
        None => world.seeds.clone(),
    };
    let total = seeds.end.saturating_sub(seeds.start).max(1);
    let mut last = Err(Failure::setup(
        seeds.start,
        "the seed range is empty".to_owned(),
    ));
    for (n, seed) in (1u64..).zip(seeds) {
        match run::run(world, seed, None) {
            (Ok(report), _) => last = Ok(report),
            (Err(mut failure), fired) => {
                failure.position = (n, total);
                let trace_file = save(&config.trace_dir, &failure).ok();
                let indices: Vec<u64> = fired.iter().map(|d| d.index).collect();
                let shrunk = if world.shrink {
                    shrink::shrink(world, &failure, &indices)
                } else {
                    None
                };
                failure.replay = Some(Box::new(Replay {
                    test: test_name(),
                    trace_file,
                    faults_fired: fired.len(),
                    shrunk,
                }));
                return Err(failure);
            }
        }
    }
    last
}

/// The running test's name: libtest names each test's thread after it.
fn test_name() -> Option<String> {
    std::thread::current()
        .name()
        .filter(|name| *name != "main")
        .map(str::to_owned)
}

fn save(dir: &Path, failure: &Failure) -> io::Result<PathBuf> {
    fs::create_dir_all(dir)?;
    let path = dir.join(format!("{:#x}.trace.jsonl", failure.seed));
    let mut text = failure.trace.join("\n");
    text.push('\n');
    fs::write(&path, text)?;
    Ok(path)
}
