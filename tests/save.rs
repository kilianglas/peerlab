use peerlab::*;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;

/// Every node asks its neighbor once per step.
struct Ring;
impl Protocol for Ring {
    type Message = u8;
    type Metrics = ();
    type Public = ();
    fn describe(_: &u8) -> (&'static str, u64) { ("number", 3) }
    async fn step(node: &Node<'_, Self>) { node.request((node.id + 1) % node.nodes(), 0).await; }
    async fn receive(_: &Node<'_, Self>, _: NodeId, _: u8) -> Option<u8> { Some(1) }
}

#[derive(Serialize, Clone, PartialEq, Debug)]
struct Outcome { now: f64, share: Option<f64>, list: Vec<u64> }
#[derive(Clone)]
struct Outcomes { fail_at: f64 }
impl<A, U> Measure<Ring, A, U> for Outcomes {
    type Result = Outcome;
    fn measure(&mut self, net: &Network<Ring>, _: &mut [()], _: &A, _: &U) -> Outcome {
        assert!(net.now() < self.fail_at, "the measurement fails");
        Outcome { now: net.now(), share: Some(f64::NAN), list: vec![1, 2] }
    }
}

fn config(threads: usize) -> Config {
    Config { seed: 7, nodes: 10, attackers: 0.2, step: 1.0, measure_every: 2.0, duration: 6.0, threads }
}
#[allow(clippy::type_complexity)]
fn ring<M>(
    threads: usize, measure: M,
) -> Experiment<impl Fn(&Config), impl Fn(&Config, NodeId, &mut Rng) -> Ring, Never, Silent, Never, M> {
    Experiment { config: config(threads), public: |_: &Config| (), protocol: |_: &Config, _: NodeId, _: &mut Rng| Ring, outages: Never, attack: Silent, application: Never, measure }
}
const WORKS: Outcomes = Outcomes { fail_at: f64::INFINITY };

/// An empty folder for one test.
fn folder(test: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("save").join(test);
    if dir.exists() { fs::remove_dir_all(&dir).unwrap(); }
    dir
}
fn files(dir: &PathBuf) -> Vec<PathBuf> {
    let mut files: Vec<_> = fs::read_dir(dir).unwrap().map(|f| f.unwrap().path()).collect();
    files.sort();
    files
}
fn lines(file: &PathBuf) -> Vec<Value> {
    fs::read_to_string(file).unwrap().lines().map(|line| serde_json::from_str(line).unwrap()).collect()
}

#[test]
fn each_measurement_is_one_line() {
    let dir = folder("lines").join("new/folder");
    let returned = run_to(&ring(1, WORKS), &dir, &json!({ "fanout": 5 })).unwrap();
    let expected = run(&ring(1, WORKS));
    assert_eq!(returned.len(), 3);
    let files = files(&dir);
    assert_eq!(files.len(), 1);
    let name = files[0].file_name().unwrap().to_str().unwrap();
    assert!(name.starts_with("seed-7-") && name.ends_with(".jsonl"), "{name}");
    let lines = lines(&files[0]);
    assert_eq!(lines.len(), 3);
    for ((line, m), expected) in lines.iter().zip(&returned).zip(&expected) {
        // As text, because NaN never equals itself.
        assert_eq!(format!("{m:?}"), format!("{expected:?}"));
        assert_eq!(line["peerlab"], env!("CARGO_PKG_VERSION"));
        assert!(line["commit"].is_null() || line["commit"].as_str().unwrap().len() >= 40);
        let config = json!({ "seed": 7, "nodes": 10, "attackers": 0.2, "step": 1.0, "measure_every": 2.0, "duration": 6.0 });
        assert_eq!(line["config"], config);
        assert_eq!(line["settings"], json!({ "fanout": 5 }));
        assert_eq!(line["period_end"], m.end);
        assert_eq!(line["conditions"], format!("{:016x}", m.conditions));
        assert_eq!(line["result"], json!({ "now": m.result.now, "share": null, "list": [1, 2] }));
        // 8 honest nodes ask in 2 steps, and 7 of them get an answer from an honest node.
        // 2 silent attackers never ask or answer.
        assert_eq!(line["traffic"], json!({
            "counts": [{ "message": "number", "cause": "upkeep", "from_attacker": false, "messages": 30, "bytes": 90 }],
            "online_seconds": 16.0,
        }));
    }
}

#[test]
fn a_finished_run_is_never_replaced() {
    let dir = folder("finished");
    run_to(&ring(1, WORKS), &dir, &1).unwrap();
    let before = fs::read(&files(&dir)[0]).unwrap();
    // The measurement would panic, so this also shows that the run doesn't start.
    let again = run_to(&ring(4, Outcomes { fail_at: 0.0 }), &dir, &1);
    assert_eq!(again.unwrap_err().kind(), ErrorKind::AlreadyExists);
    assert_eq!(fs::read(&files(&dir)[0]).unwrap(), before);
    run_to(&ring(1, WORKS), &dir, &2).unwrap();
    assert_eq!(files(&dir).len(), 2, "other settings get another file");
}

#[test]
fn a_run_that_fails_keeps_its_lines_and_can_start_again() {
    let dir = folder("unfinished");
    let failed = std::panic::catch_unwind(|| run_to(&ring(1, Outcomes { fail_at: 4.0 }), &dir, &()));
    assert!(failed.is_err());
    let partial = files(&dir);
    assert!(partial.len() == 1 && partial[0].extension().unwrap() == "partial");
    assert_eq!(lines(&partial[0]).len(), 2);
    run_to(&ring(1, WORKS), &dir, &()).unwrap();
    let complete = files(&dir);
    assert!(complete.len() == 1 && complete[0].extension().unwrap() == "jsonl");
    assert_eq!(lines(&complete[0]).len(), 3);
}

#[test]
fn the_same_run_is_saved_once_at_a_time() {
    let dir = folder("same");
    let results = parallel(&[(); 16], |_| run_to(&ring(1, WORKS), &dir, &()).map_err(|e| e.kind()));
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    let expected = [ErrorKind::AlreadyExists, ErrorKind::ResourceBusy];
    assert!(results.iter().filter_map(|r| r.as_ref().err()).all(|kind| expected.contains(kind)));
    let files = files(&dir);
    assert_eq!(files.len(), 1);
    assert_eq!(lines(&files[0]).len(), 3);
}

#[derive(Clone)]
struct NoJson;
impl<A, U> Measure<Ring, A, U> for NoJson {
    type Result = BTreeMap<(u8, u8), u8>;
    fn measure(&mut self, _: &Network<Ring>, _: &mut [()], _: &A, _: &U) -> Self::Result { BTreeMap::from([((1, 2), 3)]) }
}
#[test]
fn a_result_that_json_cannot_hold_is_an_error() {
    let dir = folder("no-json");
    assert!(run_to(&ring(1, NoJson), &dir, &BTreeMap::from([((1, 2), 3)])).is_err());
    assert!(!dir.exists(), "wrong settings create no folder");
    assert!(run_to(&ring(1, NoJson), &dir, &()).is_err());
    let files = files(&dir);
    assert!(files.len() == 1 && files[0].extension().unwrap() == "partial");
}

#[test]
fn a_run_that_is_still_going_is_left_alone() {
    let dir = folder("busy");
    let failed = std::panic::catch_unwind(|| run_to(&ring(1, Outcomes { fail_at: 4.0 }), &dir, &()));
    assert!(failed.is_err());
    let partial = files(&dir).remove(0);
    let before = fs::read(&partial).unwrap();
    let other = fs::File::open(&partial).unwrap();
    other.lock().unwrap();
    let error = run_to(&ring(1, WORKS), &dir, &()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ResourceBusy);
    assert_eq!(fs::read(&partial).unwrap(), before);
}

#[test]
fn a_wrong_config_keeps_the_unfinished_file() {
    let dir = folder("config");
    let run = |threads, measure| std::panic::catch_unwind(|| run_to(&ring(threads, measure), &dir, &()));
    assert!(run(1, Outcomes { fail_at: 4.0 }).is_err());
    let before = fs::read(&files(&dir)[0]).unwrap();
    assert!(run(0, WORKS).is_err());
    assert_eq!(fs::read(&files(&dir)[0]).unwrap(), before);
}

/// Each attacker sends one message per step.
#[derive(Clone)]
struct Shout;
impl Attack<Ring> for Shout {
    async fn step(attacker: &Attacker<'_, Ring, Self>) { attacker.node.send(0, 0); }
}
#[test]
fn traffic_has_one_entry_for_each_kind() {
    let dir = folder("traffic");
    let ring = ring(1, OnlyTraffic);
    let Experiment { config, public, protocol, outages, application, measure, .. } = ring;
    run_to(&Experiment { config, public, protocol, outages, attack: Shout, application, measure }, &dir, &()).unwrap();
    let line = lines(&files(&dir)[0]).remove(0);
    assert_eq!(line["traffic"], line["result"]);
    let kinds: Vec<_> = line["traffic"]["counts"].as_array().unwrap().iter()
        .map(|c| (c["cause"].as_str().unwrap(), c["from_attacker"].as_bool().unwrap(), c["messages"].as_u64().unwrap()))
        .collect();
    // Node 0 also answers the attackers, but nobody waits, so nothing is sent.
    assert_eq!(kinds, [("upkeep", false, 30), ("attack", true, 4)]);
}
