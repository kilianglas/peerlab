//! Gossip in a network of 100 nodes with 30 attackers and outages.

mod application;
mod attack;
mod measure;
mod protocol;

use application::Publish;
use attack::DropItems;
use measure::MeasureGossip;
use peerlab::*;
use protocol::{Beacon, Gossip};

fn main() {
    let config = Config {
        seed: 1,                // the same seed gives the same run
        nodes: 100,             // including the attackers
        attackers: 0.3,         // the share of attackers, here 30 nodes
        step: 1.0,              // the length of a step, in seconds
        measure_every: 60.0,    // the measurement period, a whole number of steps
        duration: 600.0,        // the length of the run
        threads: 1,             // more threads make large networks faster
    };

    let experiment = Experiment {
        config,
        public: |_: &Config| Beacon { minute: 0, value: 0 }, // update_public sets the first value
        protocol: |config: &Config, id, _: &mut Rng| Gossip::new(id, config.nodes, 5),  // fanout 5
        outages: RandomOutages::new(0.2, 300.0),             // 20% offline, 5 minutes on average
        attack: DropItems { dropped: 0 },                    // attackers never pass items on
        application: Publish::new(10.0),                     // one item every 10 seconds on average
        measure: MeasureGossip::default(),                   // items that arrive, duplicates and traffic
    };
    let measurements = run(&experiment);

    for m in &measurements {
        println!(
            "{:.0} s: reached {:.1}%, {:.1}% duplicates, {:.0} bytes/s per node",
            m.end, 100.0 * m.result.reached, 100.0 * m.result.duplicates, m.result.bytes_per_second,
        );
    }
}
