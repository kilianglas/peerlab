//! Kademlia lookups with fixed routing tables and different shares of attackers.
//! `cargo run --release --example kademlia -- [nodes] [shares of attackers…]`
//! With 100,000 nodes, each run needs several hundred MB of memory, and there is one run per CPU core at a time.

mod application;
mod attack;
mod bootstrap;
mod measure;
mod protocol;

use application::Lookups;
use attack::Collude;
use bootstrap::AllNodes;
use measure::{MeasureLookups, Outcome};
use peerlab::*;
use protocol::Kademlia;
use serde::Serialize;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

const SEEDS: u64 = 5;

/// The values that the general config doesn't have.
#[derive(Serialize)]
struct Settings { k: usize, alpha: usize, lookups_per_second: f64, attack: &'static str, outages: &'static str }

fn simulate(nodes: usize, attackers: f64, seed: u64, dir: &Path) -> std::io::Result<Outcome> {
    let settings = Settings { k: 20, alpha: 3, lookups_per_second: 10.0, attack: "collude", outages: "never" };
    let Settings { k, alpha, lookups_per_second, .. } = settings;
    let config = Config {
        seed,
        nodes,                  // including the attackers
        attackers,              // the share of attackers
        step: 1.0,
        measure_every: 100.0,   // one measurement with 1,000 lookups
        duration: 100.0,
        threads: 1,             // main runs several experiments at the same time
    };
    let all = AllNodes::new(&config);
    let experiment = Experiment {
        public: |_: &Config| (),
        outages: Never,
        attack: Collude { attackers: all.attackers(&config) },
        application: Lookups::new(lookups_per_second),
        measure: MeasureLookups::default(),
        protocol: |config: &Config, id, rng: &mut Rng| {
            let key = AllNodes::key(config, id);
            Kademlia { key, buckets: all.buckets(key, k, rng), k, alpha }
        },
        config,
    };
    let measurements = run_to(&experiment, dir, &settings)?;
    Ok(measurements[0].result.clone())
}

fn main() -> std::io::Result<()> {
    let mut args = std::env::args().skip(1);
    let nodes = args.next().map_or(1000, |n| n.parse().expect("the number of nodes"));
    let mut shares: Vec<f64> = args.map(|share| share.parse().expect("a share between 0 and 1")).collect();
    if shares.is_empty() { shares = vec![0.0, 0.1, 0.2, 0.3, 0.5]; }
    shares.sort_by(f64::total_cmp);
    shares.dedup();
    assert!(nodes > 1 && shares.iter().all(|s| (0.0..1.0).contains(s)), "at least 2 nodes, and shares below 1");

    let now = SystemTime::now().duration_since(UNIX_EPOCH).expect("the clock is right").as_millis();
    let dir = Path::new("results/kademlia").join(now.to_string());  // a new folder for each start
    let runs: Vec<(f64, u64)> =
        shares.iter().flat_map(|&share| (1..=SEEDS).map(move |seed| (share, seed))).collect();
    let results = parallel(&runs, |&(share, seed)| simulate(nodes, share, seed, &dir));
    let results = results.into_iter().collect::<Result<Vec<_>, _>>()?;

    println!("{nodes} nodes, average of {SEEDS} seeds");
    println!("attackers  closest honest node found  attackers in results  round trips  requests");
    for (share, results) in shares.iter().zip(results.chunks(SEEDS as usize)) {
        let average = |value: fn(&Outcome) -> f64| results.iter().map(value).sum::<f64>() / SEEDS as f64;
        println!(
            "{:>8.1}%  {:>25.1}%  {:>19.1}%  {:>11.1}  {:>8.1}",
            100.0 * share, 100.0 * average(|r| r.found_closest), 100.0 * average(|r| r.attackers),
            average(|r| r.round_trips), average(|r| r.requests),
        );
    }
    println!("saved in {}", dir.display());
    Ok(())
}
