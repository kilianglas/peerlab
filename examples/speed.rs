//! Measures how fast one run is with different numbers of threads.
//! `cargo run --release --example speed [nodes] [share of attackers]`
use peerlab::*;
use std::time::Instant;

/// Every node looks up one random key per step, over 5 hops.
struct Lookup {
    table: Vec<NodeId>,
}

fn closest(table: &[NodeId], key: u64) -> NodeId {
    let place = |id: NodeId| Rng::new(0, "", &[id as u64]).next();
    *table.iter().min_by_key(|&&id| place(id) ^ key).expect("the table is never empty")
}

impl Protocol for Lookup {
    type Message = u64;
    type Metrics = u64;
    type Public = ();
    fn describe(_: &u64) -> (&'static str, u64) {
        ("lookup", 100)
    }
    async fn step(node: &Node<'_, Self>) {
        let key = node.rng().next();
        let mut next = closest(&node.state().table, key);
        for _ in 0..5 {
            let Some(answer) = node.request(next, key).await else { break };
            next = answer as NodeId;
            *node.metrics() += 1;
        }
    }
    async fn receive(node: &Node<'_, Self>, _: NodeId, key: u64) -> Option<u64> {
        Some(closest(&node.state().table, key) as u64)
    }
}

/// Attackers answer like honest nodes and count the lookups they see.
#[derive(Clone)]
struct Watch(u64);
impl Attack<Lookup> for Watch {
    async fn receive(attacker: &Attacker<'_, Lookup, Self>, from: NodeId, key: u64) -> Option<u64> {
        attacker.change_shared(|seen| seen.0 += 1);
        Lookup::receive(&attacker.node, from, key).await
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let nodes = args.next().map_or(20_000, |n| n.parse().expect("a number of nodes"));
    let attackers = args.next().map_or(0.0, |n| n.parse().expect("a share of attackers"));
    let time = |threads| {
        let experiment = Experiment {
            config: Config {
                seed: 1, nodes, attackers, threads, step: 1.0, measure_every: 10.0, duration: 10.0,
            },
            public: |_: &Config| (),
            protocol: |config: &Config, _, rng: &mut Rng| Lookup {
                table: (0..64).map(|_| rng.below(config.nodes)).collect(),
            },
            outages: Never,
            attack: Watch(0),
            application: Never,
            measure: OnlyTraffic,
        };
        let start = Instant::now();
        let measurements = run(&experiment);
        (start.elapsed().as_secs_f64(), measurements)
    };
    let (one, expected) = time(1);
    println!("{nodes} nodes, {:.0}% attackers", 100.0 * attackers);
    println!("1 thread: {one:.2} s");
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    for threads in [2, 4, 8, 16, 32, 64].into_iter().filter(|&t| t <= cores) {
        let (seconds, measurements) = time(threads);
        assert_eq!(measurements, expected);
        println!("{threads} threads: {seconds:.2} s, {:.1} times as fast", one / seconds);
    }
}
