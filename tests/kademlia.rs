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
use protocol::{closest, closest_of_sorted, Contact, Kademlia, Key, Message};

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
    measurements(config, attack).remove(0).result
}
fn measurements(config: &Config, attack: impl Attack<Kademlia>) -> Vec<Measurement<(Vec<Lookup>, Outcome)>> {
    let all = AllNodes::new(config);
    let protocol = |config: &Config, id, rng: &mut Rng| {
        let key = AllNodes::key(config, id);
        Kademlia { key, buckets: all.buckets(key, K, rng), k: K, alpha: 3 }
    };
    let (application, measure) = (Lookups::new(10.0), Both(MeasureLookups::default()));
    let experiment = Experiment {
        config: config.clone(), public: |_: &Config| (), protocol, outages: Never, attack, application, measure,
    };
    run(&experiment)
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
        assert!(buckets.last().is_some_and(|last| !last.is_empty()), "no empty buckets at the end");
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
fn lookups_take_a_few_more_round_trips_in_a_larger_network() {
    let [small, large] = [250, 4000].map(|nodes| simulate(&config(nodes, 0.0), Silent).1.round_trips);
    assert!(small + 0.3 < large && large < small + 4.0, "{small} and {large} round trips");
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

/// Nodes with these keys, sorted.
fn nodes(keys: &[Key]) -> AllNodes {
    let mut keys = keys.to_vec();
    keys.sort();
    AllNodes(keys.into_iter().enumerate().map(|(id, key)| Contact { id, key }).collect())
}

#[test]
fn buckets_work_at_the_edges_of_the_key_space() {
    let all = nodes(&[0, 1, 2, Key::MAX - 1, Key::MAX]);
    let sizes = |key| -> Vec<usize> { all.buckets(key, K, &mut Rng::new(1, "test", &[])).iter().map(Vec::len).collect() };
    let mut expected = vec![0; 64];
    (expected[0], expected[62], expected[63]) = (2, 1, 1);
    assert_eq!(sizes(0), expected);
    (expected[0], expected[62], expected[63]) = (3, 0, 1);
    assert_eq!(sizes(Key::MAX), expected);
}

#[test]
fn every_node_has_the_same_chance_to_be_in_a_bucket() {
    let all = nodes(&(0..50).map(|i| (1 << 63) + i).chain([0]).collect::<Vec<_>>());
    let mut picked = std::collections::BTreeMap::new();
    for seed in 0..5000 {
        for contact in &all.buckets(0, K, &mut Rng::new(seed, "test", &[]))[0] { *picked.entry(contact.id).or_insert(0) += 1; }
    }
    assert_eq!(picked.len(), 50);
    assert!(picked.values().all(|times| (1800..2200).contains(times)), "{picked:?}");
}

#[test]
fn the_search_in_sorted_contacts_is_exact() {
    let mut rng = Rng::new(1, "test", &[]);
    for size in [0, 1, 2, 19, 20, 21, 300] {
        let spread: Vec<Key> = (0..size).map(|_| rng.next()).collect();
        let dense: Vec<Key> = (0..size).map(|i| 1000 + i).collect();
        for all in [nodes(&spread), nodes(&dense)] {
            for target in [0, 1010, Key::MAX, rng.next(), rng.next()] {
                for count in [1, 2, K] {
                    assert_eq!(closest_of_sorted(&all.0, target, count), closest(all.0.iter().copied(), target, count));
                }
            }
        }
    }
}

#[test]
fn a_run_depends_only_on_config_and_seed() {
    let text = |seed, threads| {
        let config = Config { seed, threads, ..config(1000, 0.3) };
        format!("{:?}", measurements(&config, collude(&config)))
    };
    assert_eq!(text(1, 1), text(1, 4));
    assert_ne!(text(1, 1), text(2, 1));
}

#[test]
fn each_lookup_is_measured_once() {
    let config = Config { measure_every: 5.0, ..config(300, 0.3) };
    let silent = measurements(&config, Silent);
    let colluding = measurements(&config, collude(&config));
    assert_eq!(silent.iter().map(|m| m.result.1.lookups).collect::<Vec<_>>(), [50; 4]);
    for (a, b) in silent.iter().zip(&colluding) { assert_eq!(a.conditions, b.conditions); }
}

/// Answers with the node that asks, with one attacker many times, and with more than k nodes.
#[derive(Clone)]
struct Garbage(Vec<Contact>);
impl Attack<Kademlia> for Garbage {
    async fn receive(attacker: &Attacker<'_, Kademlia, Self>, from: NodeId, _: Message) -> Option<Message> {
        let all = &attacker.shared().0;
        let mut nodes = vec![all[from]; 2];
        nodes.extend([all[attacker.node.id]; 10]);
        nodes.extend(all);
        Some(Message::Nodes(nodes))
    }
}
#[test]
fn lookups_survive_garbage() {
    let config = config(1000, 0.3);
    let (lookups, _) = simulate(&config, Garbage(contacts(&config)));
    for Lookup { from, target, found } in lookups {
        let distances: Vec<_> = found.closest.iter().map(|c| c.key ^ target).collect();
        assert!(distances.is_sorted_by(|a, b| a < b), "sorted, and no node twice");
        assert!(found.closest.len() == K && found.closest.iter().all(|c| c.id != from));
    }
}

/// Measures the traffic and the number of requests.
#[derive(Clone)]
struct Requests;
impl<A> Measure<Kademlia, A, Lookups> for Requests {
    type Result = (Traffic, u64);
    fn measure(&mut self, net: &Network<Kademlia>, _: &mut [()], _: &A, lookups: &Lookups) -> Self::Result {
        (net.traffic(), lookups.done.iter().map(|lookup| lookup.found.requests).sum())
    }
}
#[test]
fn traffic_counts_all_requests_and_answers() {
    let config = config(300, 0.0);
    let all = AllNodes::new(&config);
    let (traffic, requests) = run(&Experiment {
        config, public: |_: &Config| (), outages: Never, attack: Silent, application: Lookups::new(10.0), measure: Requests,
        protocol: |config: &Config, id, rng: &mut Rng| {
            let key = AllNodes::key(config, id);
            Kademlia { key, buckets: all.buckets(key, K, rng), k: K, alpha: 3 }
        },
    }).remove(0).result;
    let counts: Vec<_> = traffic.counts.iter().map(|(kind, count)| (kind.message, kind.cause, count.messages, count.bytes)).collect();
    let sizes = [92, 60 + 38 * K as u64];
    assert_eq!(counts, [
        ("find_node", Cause::Application, requests, requests * sizes[0]),
        ("nodes", Cause::Application, requests, requests * sizes[1]),
    ]);
}
