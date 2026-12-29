use peerlab::*;
use std::collections::HashSet;

#[derive(Clone, Copy)]
struct Item(usize);                                      // the number of the item

#[derive(Default)]
struct Counts { received: u64, duplicates: u64 }          // what each node counts

struct Beacon { minute: u64, value: u64 }                // a public random value

struct Gossip {
    view: Vec<NodeId>,                                   // all other nodes
    fanout: usize,                                       // how many of them get each item
    seen: HashSet<usize>,
    to_forward: Vec<(Item, f64)>,
}

impl Gossip {
    fn new(id: NodeId, nodes: usize, fanout: usize) -> Self {
        let view = (0..nodes).filter(|&other| other != id).collect();
        Gossip { view, fanout, seen: HashSet::new(), to_forward: vec![] }
    }
    fn store(node: &mut Node<Self>, item: Item) -> bool {  // returns whether the item is new
        let now = node.now();
        let new = node.state().seen.insert(item.0);
        if new { node.state().to_forward.push((item, now)); }
        new
    }
    fn choose_peers(node: &mut Node<Self>) -> Vec<NodeId> {  // the beacon decides, new peers in every step
        let mut random = Rng::new(node.public().value, "peers", &[node.id as u64, node.now() as u64]);
        let mut view = node.state().view.clone();
        (0..node.state().fanout).map(|_| view.swap_remove(random.below(view.len()))).collect()
    }
}

impl Protocol for Gossip {
    type Message = Item;
    type Metrics = Counts;
    type Public = Beacon;

    fn describe(_: &Item) -> (&'static str, u64) { ("item", 500) }

    fn update_public(beacon: &mut Beacon, now: f64, rng: &mut Rng) {
        let minute = (now / 60.0) as u64;                // a new value every minute
        if now == 0.0 || minute > beacon.minute {
            *beacon = Beacon { minute, value: rng.next() };
        }
    }

    fn receive(node: &mut Node<Self>, _from: NodeId, item: Item) -> Option<Item> {
        let new = Gossip::store(node, item);
        node.metrics().received += 1;
        if !new { node.metrics().duplicates += 1; }
        None                                             // no answer
    }

    fn step(node: &mut Node<Self>) {
        let now = node.now();
        let peers = Gossip::choose_peers(node);
        for (item, received) in std::mem::take(&mut node.state().to_forward) {
            if received == now {                         // arrived in this step: wait for the next
                node.state().to_forward.push((item, received));
                continue;
            }
            for &peer in &peers {
                node.request(peer, item);
            }
        }
    }
}

#[derive(Clone)]
struct DropItems { dropped: u64 }                        // shared by all attackers

impl Attack<Gossip> for DropItems {
    fn receive(attacker: &mut Attacker<Gossip, Self>, _from: NodeId, _item: Item) -> Option<Item> {
        attacker.shared().dropped += 1;                  // count it, but don't pass it on
        None
    }
}

#[derive(Clone)]
struct Publish { every: f64, times: Vec<f64> }

impl Publish {
    fn new(every: f64) -> Self { Publish { every, times: vec![] } }
}

impl Application<Gossip> for Publish {
    fn use_network(&mut self, net: &mut Network<Gossip>) {
        for _ in 0..net.events(1.0 / self.every) {       // at random times
            let item = Item(self.times.len());
            self.times.push(net.now());
            let author = net.pick();
            Gossip::store(&mut net.node(author), item);
        }
    }
}

#[derive(Clone, Default)]
struct MeasureGossip { measured: usize }                 // how many items are measured already

#[derive(Debug)]
struct Outcome { reached: f64, duplicates: f64, bytes_per_second: f64 }

impl<A> Measure<Gossip, A, Publish> for MeasureGossip {
    type Result = Outcome;

    fn measure(&mut self, net: &Network<Gossip>, metrics: &mut [Counts], _: &A, publish: &Publish)
        -> Outcome
    {
        let (mut reached, mut expected) = (0, 0);
        while self.measured < publish.times.len() {
            if net.now() - publish.times[self.measured] < 10.0 { break; }    // still spreading
            for id in net.honest_online() {
                reached += net.state(id).seen.contains(&self.measured) as u64;
                expected += 1;
            }
            self.measured += 1;
        }
        let (mut received, mut duplicates) = (0, 0);
        for counts in metrics {
            let counts = std::mem::take(counts);         // read and reset
            received += counts.received;
            duplicates += counts.duplicates;
        }
        Outcome {
            reached: reached as f64 / expected as f64,
            duplicates: duplicates as f64 / received as f64,
            bytes_per_second: net.traffic().bytes_per_second_of("item"),
        }
    }
}

#[derive(Clone)]
struct Blackout { from: f64, until: f64 }

impl<P: Protocol> Outages<P> for Blackout {
    fn step(&mut self, net: &Network<P>, _rng: &mut Rng) -> Vec<Switch> {
        let dark = net.now() >= self.from && net.now() < self.until;
        let half = 0..net.config().honest_nodes().len() / 2;
        half.map(|id| if dark { Switch::Off(id) } else { Switch::On(id) }).collect()
    }
}

fn main() {
    let config = Config {
        seed: 1, nodes: 100, attackers: 0.3,
        step: 1.0, measure_every: 60.0, duration: 600.0, // all times in seconds
    };

    let experiment = Experiment {
        config,
        public: |_: &Config| Beacon { minute: 0, value: 0 },
        protocol: |config: &Config, id, _: &mut Rng| Gossip::new(id, config.nodes, 5),
        outages: RandomOutages::new(0.2, 300.0),         // 20% offline, 5 minutes on average
        attack: DropItems { dropped: 0 },
        application: Publish::new(10.0),
        measure: MeasureGossip::default(),
    };
    let measurements = run(&experiment);
    print(&measurements);

    let seeds: Vec<u64> = (1..=8).collect();
    let runs = parallel(&seeds, |&seed| {
        let mut experiment = experiment.clone();
        experiment.config.seed = seed;
        run(&experiment)
    });
    assert_eq!(format!("{:?}", runs[0]), format!("{measurements:?}"), "same seed, same result");

    println!("silent");
    let Experiment { config, public, protocol, outages, application, measure, .. } = experiment;
    let silent = run(&Experiment { config: config.clone(), public, protocol, outages, attack: Silent, application: application.clone(), measure: measure.clone() });
    print(&silent);
    assert!(measurements.iter().zip(&silent).all(|(a, b)| a.conditions == b.conditions));
    println!("blackout");
    let (outages, config) = (Blackout { from: 120.0, until: 300.0 }, Config { attackers: 0.0, ..config });
    print(&run(&Experiment { config, public, protocol, outages, attack: Silent, application, measure }));
}

fn print(measurements: &[Measurement<Outcome>]) {
    for m in measurements {
        println!(
            "{:.0} s: reached {:.1}%, {:.1}% duplicates, {:.0} bytes/s per node",
            m.end, 100.0 * m.result.reached, 100.0 * m.result.duplicates, m.result.bytes_per_second,
        );
    }
}
