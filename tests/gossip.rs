#[path = "../examples/gossip/protocol.rs"]
#[allow(dead_code)]
mod protocol;

use peerlab::*;
use protocol::{Beacon, Gossip, Item};

/// Sends an item before the first step, so that it arrives in the same step.
#[derive(Clone)]
struct SendAtStart;
impl Attack<Gossip> for SendAtStart {
    async fn start(attacker: &Attacker<'_, Gossip, Self>) {
        attacker.node.send(0, Item(7));
    }
}

#[test]
fn items_wait_for_the_next_step() {
    let config = Config {
        seed: 1, nodes: 10, attackers: 0.1, step: 1.0, measure_every: 1.0, duration: 2.0, threads: 1,
    };
    let measurements = run(&Experiment {
        config,
        public: |_: &Config| Beacon { minute: 0, value: 0 },
        protocol: |config: &Config, id, _: &mut Rng| Gossip::new(id, config.nodes, 5),
        outages: Never,
        attack: SendAtStart,
        application: Never,
        measure: OnlyTraffic,
    });
    let sent: Vec<u64> = measurements
        .iter()
        .map(|m| m.result.counts.iter().filter(|(k, _)| !k.from_attacker).map(|(_, c)| c.messages).sum())
        .collect();
    assert_eq!(sent, [0, 5]);
}
