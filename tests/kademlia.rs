#[path = "../examples/kademlia/application.rs"]
mod application;
#[path = "../examples/kademlia/attack.rs"]
mod attack;
#[path = "../examples/kademlia/bootstrap.rs"]
mod bootstrap;
#[path = "../examples/kademlia/measure.rs"]
mod measure;
#[path = "../examples/kademlia/protocol.rs"]
mod protocol;

use application::{Lookup, Lookups};
use attack::Collude;
use bootstrap::AllNodes;
use measure::{MeasureLookups, Outcome};
use peerlab::*;
use protocol::{closest, Contact, Kademlia};

const K: usize = 20;

fn config(nodes: usize, attackers: f64) -> Config {
    Config { seed: 1, nodes, attackers, step: 1.0, measure_every: 20.0, duration: 20.0, threads: 1 }
}
fn contacts(config: &Config) -> Vec<Contact> {
    config.all_nodes().map(|id| Contact { id, key: AllNodes::key(config, id) }).collect()
}

/// Returns all lookups and what `MeasureLookups` makes of them.
#[derive(Clone)]
struct Both(MeasureLookups);
impl<A> Measure<Kademlia, A, Lookups> for Both {
    type Result = (Vec<Lookup>, Outcome);
    fn measure(&mut self, net: &Network<Kademlia>, metrics: &mut [()], attack: &A, lookups: &Lookups) -> Self::Result {
        (lookups.done.clone(), self.0.measure(net, metrics, attack, lookups))
    }
}
fn simulate(config: &Config, attack: impl Attack<Kademlia>) -> (Vec<Lookup>, Outcome) {
    let all = AllNodes::new(config);
    let protocol = |config: &Config, id, rng: &mut Rng| {
        let key = AllNodes::key(config, id);
        Kademlia { key, buckets: all.buckets(key, K, rng), k: K, alpha: 3 }
    };
    let (application, measure) = (Lookups::new(10.0, 1), Both(MeasureLookups::default()));
    let experiment = Experiment {
        config: config.clone(), public: |_: &Config| (), protocol, outages: Never, attack, application, measure,
    };
    run(&experiment).remove(0).result
}
fn collude(config: &Config) -> Collude {
    Collude { attackers: AllNodes::new(config).attackers(config) }
}

#[test]
fn buckets_hold_random_nodes_of_their_range() {
    let config = config(500, 0.0);
    let (all, contacts) = (AllNodes::new(&config), contacts(&config));
    for me in &contacts {
        let buckets = all.buckets(me.key, K, &mut Rng::new(1, "test", &[me.id as u64]));
        assert_eq!(buckets.len(), 64);
        for (shared, bucket) in buckets.iter().enumerate() {
            let fits = |c: &&Contact| c.id != me.id && (c.key ^ me.key).leading_zeros() as usize == shared;
            assert!(bucket.iter().all(|c| fits(&c)));
            assert_eq!(bucket.len(), contacts.iter().filter(fits).count().min(K));
            let mut ids: Vec<_> = bucket.iter().map(|c| c.id).collect();
            ids.sort();
            ids.dedup();
            assert_eq!(ids.len(), bucket.len(), "no node is in a bucket twice");
        }
    }
}

#[test]
fn lookups_find_the_closest_nodes() {
    let config = config(1000, 0.0);
    let (lookups, outcome) = simulate(&config, Silent);
    assert_eq!(lookups.len(), 200);
    let correct = lookups.iter().filter(|lookup| {
        let others = contacts(&config).into_iter().filter(|c| c.id != lookup.from);
        closest(others, lookup.target, K) == lookup.found.closest
    });
    let correct = correct.count();
    assert!(correct >= 198, "only {correct} of 200 results are right");
    assert_eq!((outcome.lookups, outcome.found_closest, outcome.attackers), (200, 1.0, 0.0));
}

#[test]
fn lookups_take_a_few_more_rounds_in_a_larger_network() {
    let [small, large] = [250, 4000].map(|nodes| simulate(&config(nodes, 0.0), Silent).1.rounds);
    assert!(small + 0.3 < large && large < small + 4.0, "{small} and {large} rounds");
}

#[test]
fn colluding_attackers_hide_honest_nodes() {
    let shares = [0.1, 0.5, 0.8].map(|share| {
        let config = config(1000, share);
        let (lookups, outcome) = simulate(&config, collude(&config));
        assert!(lookups.iter().all(|lookup| !config.attacker_nodes().contains(&lookup.from)));
        assert!(outcome.attackers > share - 0.03, "{outcome:?}");
        outcome.found_closest
    });
    assert!(shares[0] > 0.98 && shares[0] > shares[1] && shares[1] > shares[2], "{shares:?}");
}

#[test]
fn lookups_get_past_silent_attackers() {
    let config = config(1000, 0.5);
    let (lookups, outcome) = simulate(&config, Silent);
    assert_eq!(outcome.attackers, 0.0);
    let correct = lookups.iter().filter(|lookup| {
        let honest = |c: &Contact| c.id != lookup.from && config.honest_nodes().contains(&c.id);
        // Half of the nodes in each answer are silent, so a lookup can miss honest nodes farther away.
        closest(contacts(&config).into_iter().filter(honest), lookup.target, 5) == lookup.found.closest[..5]
    });
    let correct = correct.count();
    assert!(correct >= 190, "only {correct} of 200 results are right");
    let colluding = simulate(&config, collude(&config)).1;
    assert!(outcome.found_closest > colluding.found_closest, "{outcome:?} {colluding:?}");
}

#[test]
fn a_network_smaller_than_a_bucket_returns_all_others() {
    let (lookups, _) = simulate(&config(5, 0.0), Silent);
    assert!(lookups.iter().all(|lookup| lookup.found.closest.len() == 4));
}
