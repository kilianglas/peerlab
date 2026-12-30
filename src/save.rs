//! Saves the measurements of a run as JSON Lines.
use crate::{run_each, Application, Attack, Config, Count, Experiment, Kind, Measure, Measurement, NodeId, Outages, Protocol, Rng, Traffic};
use serde::ser::{Serialize, SerializeSeq, Serializer};
use serde_json::{to_value, Value};
use std::collections::BTreeMap;
use std::fs::{self, File, TryLockError};
use std::io::{Error, ErrorKind, Result, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

/// One line of a file. Config and settings repeat, so that each line stands on its own.
#[derive(serde::Serialize)]
struct Line<'a, R> {
    peerlab: &'static str,
    commit: Option<&'a str>,
    config: &'a Value,
    settings: &'a Value,
    period_end: f64,
    /// As text, because many programs round numbers above 2^53.
    conditions: String,
    result: &'a R,
    traffic: Traffic,
}

#[derive(serde::Serialize)]
struct Row<'a> {
    #[serde(flatten)]
    kind: &'a Kind,
    #[serde(flatten)]
    count: &'a Count,
}
/// Saves the counts as a list, because JSON allows only text as the key of a map.
pub(crate) fn counts<S: Serializer>(counts: &BTreeMap<Kind, Count>, to: S) -> std::result::Result<S::Ok, S::Error> {
    let mut list = to.serialize_seq(Some(counts.len()))?;
    for (kind, count) in counts {
        list.serialize_element(&Row { kind, count })?;
    }
    list.end()
}

/// The commit of the experiment's repository, with `-dirty` after it if tracked files have changed.
fn commit() -> Option<&'static str> {
    static COMMIT: OnceLock<Option<String>> = OnceLock::new();
    COMMIT.get_or_init(read_commit).as_deref()
}
fn read_commit() -> Option<String> {
    let mut git = Command::new("git");
    // Cargo sets this for `cargo run`, which can start in any directory.
    if let Some(dir) = std::env::var_os("CARGO_MANIFEST_DIR") {
        git.current_dir(dir);
    }
    let output = git.args(["describe", "--always", "--dirty", "--abbrev=40", "--exclude=*"]).output().ok()?;
    let commit = String::from_utf8(output.stdout).ok()?.trim().to_string();
    (output.status.success() && !commit.is_empty()).then_some(commit)
}

/// Where `run_to` saves a run: the seed, and a hash of config and settings.
fn path(dir: &Path, seed: u64, config: &Value, settings: &Value) -> PathBuf {
    let hash = Rng::new(0, &format!("{config}{settings}"), &[]).next();
    dir.join(format!("seed-{seed}-{hash:016x}.jsonl"))
}

fn exists(path: &Path) -> Result<()> {
    match path.try_exists()? {
        true => Err(Error::new(ErrorKind::AlreadyExists, format!("{} exists already", path.display()))),
        false => Ok(()),
    }
}

/// Like `run`, and saves each measurement to a file in `dir` as soon as it is there.
/// `settings` are the values that the config doesn't have. Fails with `AlreadyExists` if the run is saved already.
pub fn run_to<
    P: Protocol,
    O: Outages<P>,
    A: Attack<P>,
    U: Application<P>,
    M: Measure<P, A, U, Result: Serialize>,
>(
    experiment: &Experiment<impl Fn(&Config) -> P::Public, impl Fn(&Config, NodeId, &mut Rng) -> P, O, A, U, M>,
    dir: impl AsRef<Path>,
    settings: &impl Serialize,
) -> Result<Vec<Measurement<M::Result>>> {
    experiment.config.periods();
    let (mut config, mut settings) = (to_value(&experiment.config)?, to_value(settings)?);
    // Another crate can make `serde_json` keep the order of the fields, which would change the name.
    config.sort_all_objects();
    settings.sort_all_objects();
    let path = path(dir.as_ref(), experiment.config.seed, &config, &settings);
    exists(&path)?;
    fs::create_dir_all(&dir)?;
    let partial = path.with_extension("jsonl.partial");
    let mut file = File::options().create(true).append(true).open(&partial)?;
    file.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => Error::new(ErrorKind::ResourceBusy, format!("{} is being written", partial.display())),
        TryLockError::Error(error) => error,
    })?;
    // Another process may have finished the same run before the lock was free.
    if let Err(error) = exists(&path) {
        let _ = fs::remove_file(&partial);
        return Err(error);
    }
    file.set_len(0)?;
    let measurements = run_each(experiment, |net, m| {
        let line = Line {
            peerlab: env!("CARGO_PKG_VERSION"),
            commit: commit(),
            config: &config,
            settings: &settings,
            period_end: m.end,
            conditions: format!("{:016x}", m.conditions),
            result: &m.result,
            traffic: net.traffic(),
        };
        let mut line = serde_json::to_vec(&line)?;
        line.push(b'\n');
        file.write_all(&line)
    })?;
    file.sync_all()?;
    // Unlike `rename`, this never replaces a file.
    fs::hard_link(&partial, &path)?;
    fs::remove_file(&partial)?;
    Ok(measurements)
}
