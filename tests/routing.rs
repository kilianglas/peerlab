use peerlab::*;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Msg { Ask, Answer, Check, Hop(u32) }
#[derive(Default)]
struct Probe { asked: u32, hops: Vec<(u32, f64)>, last: Option<(u32, f64)>, starts: u32, nest: bool }

impl Protocol for Probe {
    type Message = Msg;
    type Metrics = u32;                      // messages received
    type Public = ();
    fn describe(m: &Msg) -> (&'static str, u64) {
        match m { Msg::Ask => ("ask", 10), Msg::Answer => ("answer", 7), Msg::Check => ("check", 3), Msg::Hop(_) => ("hop", 1) }
    }
    async fn receive(node: &Node<'_, Self>, from: NodeId, m: Msg) -> Option<Msg> {
        node.state().asked += 1;
        *node.metrics() += 1;
        match m {
            Msg::Ask => { node.request(from, Msg::Check).await?; Some(Msg::Answer) }
            Msg::Check => { if node.state().nest { node.request(from, Msg::Ask).await; } Some(Msg::Answer) }
            Msg::Hop(n) => { let now = node.now(); node.state().hops.push((n, now)); node.state().last = Some((n, now)); None }
            Msg::Answer => None,
        }
    }
    async fn step(node: &Node<'_, Self>) {
        let now = node.now();
        let last = node.state().last;
        if let Some((n, t)) = last {
            if t < now { node.state().last = None; let to = node.id + 1; if to < node.nodes() { node.request(to, Msg::Hop(n + 1)).await; } }
        }
    }
    async fn start(node: &Node<'_, Self>) { node.state().starts += 1; }
}
#[derive(Clone)]
struct Once(fn(&mut Network<Probe>));
impl Application<Probe> for Once {
    fn use_network(&mut self, net: &mut Network<Probe>) { if net.now() == 0.0 { (self.0)(net) } }
}
#[derive(Clone)]
struct Seen;
struct Result { hops: usize, starts: u32, received: u32, traffic: Traffic, sent: Vec<u64> }
impl<A, U> Measure<Probe, A, U> for Seen {
    type Result = Result;
    fn measure(&mut self, net: &Network<Probe>, metrics: &mut [u32], _: &A, _: &U) -> Result {
        let nodes = 0..net.nodes();
        for (n, t) in nodes.clone().flat_map(|i| net.state(i).hops.clone()) { assert_eq!(n as f64, t, "one hop per step"); }
        Result {
            hops: nodes.clone().map(|i| net.state(i).hops.len()).sum(),
            starts: nodes.clone().map(|i| net.state(i).starts).sum(),
            received: metrics.iter_mut().map(std::mem::take).sum(),
            traffic: net.traffic(),
            sent: nodes.map(|i| net.traffic_of(i).iter().map(|c| c.1.messages).sum()).collect(),
        }
    }
}
fn probe<O: Outages<Probe>>(nodes: usize, outages: O, nest: bool, application: Once) -> Vec<Measurement<Result>> {
    let config = Config { seed: 1, nodes, attackers: 0.0, step: 1.0, measure_every: 20.0, duration: 20.0, threads: 1 };
    let protocol = move |_: &Config, _, _: &mut Rng| Probe { nest, ..Probe::default() };
    run(&Experiment { config, public: |_: &Config| (), protocol, outages, attack: Silent, application, measure: Seen })
}
#[test]
fn nested_requests_keep_the_cause() {
    let measurements = probe(3, Never, false, Once(|net| {
        assert_eq!(net.call(0, |node| async move { node.request(1, Msg::Ask).await }), Some(Msg::Answer));
        assert_eq!((net.state(0).asked, net.state(1).asked), (1, 1));
    }));
    let sent: Vec<_> = measurements[0].result.traffic.counts.iter().map(|(k, t)| (k.message, k.cause, t.messages, t.bytes)).collect();
    let e = Cause::Application;
    assert_eq!(sent, [("answer", e, 2, 14), ("ask", e, 1, 10), ("check", e, 1, 3)]);
    assert_eq!(measurements[0].result.sent, [2, 2, 0]);
}
#[test]
fn stored_messages_move_one_hop_per_step() {
    let measurements = probe(10, Never, false, Once(|net| { net.call(0, |node| async move { node.request(1, Msg::Hop(0)).await }); }));
    assert_eq!(measurements[0].result.hops, 9);
}
#[test]
#[should_panic(expected = "nested requests")]
fn endless_requests_stop() {
    probe(2, Never, true, Once(|net| { net.call(0, |node| async move { node.request(1, Msg::Ask).await }); }));
}
#[derive(Clone)]
struct OffOn;
impl<P: Protocol> Outages<P> for OffOn {
    fn step(&mut self, net: &Network<P>, _: &mut Rng) -> Vec<Switch> {
        match net.now() as u32 { 0 => vec![Switch::Off(1)], 5 => vec![Switch::On(1)], _ => vec![] }
    }
}
#[test]
fn offline_nodes_get_nothing_but_traffic_counts() {
    let measurements = probe(3, OffOn, false, Once(|net| {
        assert_eq!(net.call(0, |node| async move { node.request(1, Msg::Ask).await }), None);
        assert_eq!(net.state(1).asked, 0);
    }));
    assert_eq!(measurements[0].result.traffic.counts.values().map(|t| t.messages).sum::<u64>(), 1);
    assert_eq!(measurements[0].result.starts, 4);    // three nodes, and node 1 again after its outage
}
#[test]
fn attackers_are_fixed_and_always_online() {
    #[derive(Clone)]
    struct Off;
    impl<P: Protocol> Outages<P> for Off {
        fn step(&mut self, net: &Network<P>, _: &mut Rng) -> Vec<Switch> { (0..net.nodes()).map(Switch::Off).collect() }
    }
    #[derive(Clone)]
    struct Read;
    impl<A, U> Measure<Probe, A, U> for Read {
        type Result = Vec<NodeId>;
        fn measure(&mut self, net: &Network<Probe>, _: &mut [u32], _: &A, _: &U) -> Vec<NodeId> {
            assert!((0..net.nodes()).all(|i| net.is_online(i) == net.is_attacker(i) && net.state(i).starts == !net.is_attacker(i) as u32));
            assert!(net.config().honest_nodes().chain(net.config().attacker_nodes()).eq(net.config().all_nodes()));
            (0..net.nodes()).filter(|&i| net.is_attacker(i)).collect()
        }
    }
    let attackers = |seed, share| {
        let config = Config { seed, nodes: 100, attackers: share, step: 1.0, measure_every: 1.0, duration: 4.0, threads: 1 };
        let protocol = |_: &Config, _, _: &mut Rng| Probe::default();
        let measurements = run(&Experiment { config, public: |_: &Config| (), protocol, outages: Off, attack: Silent, application: Never, measure: Read });
        assert!(measurements.iter().all(|m| m.result == measurements[0].result));
        measurements[0].result.clone()
    };
    let last = |n: usize| (100 - n..100).collect::<Vec<_>>();
    assert_eq!([0.0, 0.3, 1.0].map(|share| attackers(1, share)), [last(0), last(30), last(100)]);
    assert_eq!(attackers(1, 0.3), attackers(2, 0.3));
}
#[test]
fn metrics_and_traffic_start_again_after_each_period() {
    let config = Config { seed: 1, nodes: 3, attackers: 0.0, step: 1.0, measure_every: 1.0, duration: 2.0, threads: 1 };
    let application = Once(|net| { net.call(0, |node| async move { node.request(1, Msg::Hop(0)).await }); });
    let protocol = |_: &Config, _, _: &mut Rng| Probe::default();
    let measurements = run(&Experiment { config, public: |_: &Config| (), protocol, outages: Never, attack: Silent, application, measure: Seen });
    let results: Vec<_> = measurements.iter().map(|m| (m.end, m.result.received, m.result.sent.clone())).collect();
    assert_eq!(results, [(1.0, 1, vec![1, 0, 0]), (2.0, 1, vec![0, 1, 0])]);
}
#[test]
fn only_traffic_needs_no_metrics_or_application() {
    let config = Config { seed: 1, nodes: 3, attackers: 0.0, step: 1.0, measure_every: 1.0, duration: 1.0, threads: 1 };
    let protocol = |_: &Config, _, _: &mut Rng| Probe::default();
    let measurements = run(&Experiment { config, public: |_: &Config| (), protocol, outages: Never, attack: Silent, application: Never, measure: OnlyTraffic });
    assert!(measurements[0].result.counts.is_empty());
}
#[test]
fn start_runs_once_per_attacker_before_the_first_step() {
    #[derive(Clone)]
    struct Log(Vec<(NodeId, f64, usize)>);
    impl Attack<Probe> for Log {
        async fn start(attacker: &Attacker<'_, Probe, Self>) {
            let entry = (attacker.node.id, attacker.node.now(), attacker.config().attacker_nodes().len());
            attacker.change_shared(move |log| log.0.push(entry));
            let honest = attacker.config().honest_nodes().start;
            attacker.node.request(honest, Msg::Hop(0)).await;
        }
        async fn step(attacker: &Attacker<'_, Probe, Self>) { assert_eq!(attacker.shared().0.len(), 2); }
    }
    #[derive(Clone)]
    struct Read;
    impl<U> Measure<Probe, Log, U> for Read {
        type Result = (Log, Traffic);
        fn measure(&mut self, net: &Network<Probe>, _: &mut [u32], attack: &Log, _: &U) -> Self::Result { (attack.clone(), net.traffic()) }
    }
    let config = Config { seed: 1, nodes: 3, attackers: 0.67, step: 1.0, measure_every: 3.0, duration: 3.0, threads: 1 };
    let protocol = |_: &Config, _, _: &mut Rng| Probe::default();
    let measurements = run(&Experiment { config, public: |_: &Config| (), protocol, outages: Never, attack: Log(vec![]), application: Never, measure: Read });
    let (log, traffic) = &measurements[0].result;
    assert_eq!(log.0.len(), 2);
    assert!(log.0.iter().all(|e| (e.1, e.2) == (0.0, 2)));
    let attack: u64 = traffic.counts.iter().filter(|(k, _)| k.cause == Cause::Attack && k.from_attacker).map(|(_, c)| c.messages).sum();
    assert_eq!(attack, 2);
}
#[test]
fn stop_runs_once_while_the_node_is_online() {
    #[derive(Default)]
    struct Leave { left: Vec<NodeId>, stops: usize }
    impl Protocol for Leave {
        async fn step(_: &Node<'_, Self>) {}
        type Message = ();
        type Metrics = ();
    type Public = ();
        fn describe(_: &()) -> (&'static str, u64) { ("goodbye", 1) }
        async fn receive(node: &Node<'_, Self>, from: NodeId, _: ()) -> Option<()> { node.state().left.push(from); Some(()) }
        async fn stop(node: &Node<'_, Self>) { node.state().stops += 1; assert_eq!(node.request(0, ()).await, Some(())); }
    }
    #[derive(Clone)]
    struct Off;
    impl<P: Protocol> Outages<P> for Off {
        fn step(&mut self, _: &Network<P>, _: &mut Rng) -> Vec<Switch> { vec![Switch::Off(1)] }
    }
    #[derive(Clone)]
    struct Read;
    impl<A, U> Measure<Leave, A, U> for Read {
        type Result = (Vec<NodeId>, Vec<usize>, bool);
        fn measure(&mut self, net: &Network<Leave>, _: &mut [()], _: &A, _: &U) -> Self::Result {
            (net.state(0).left.clone(), (0..3).map(|i| net.state(i).stops).collect(), net.is_online(1))
        }
    }
    let config = Config { seed: 1, nodes: 3, attackers: 0.0, step: 1.0, measure_every: 2.0, duration: 2.0, threads: 1 };
    let protocol = |_: &Config, _, _: &mut Rng| Leave::default();
    let measurements = run(&Experiment { config, public: |_: &Config| (), protocol, outages: Off, attack: Silent, application: Never, measure: Read });
    assert_eq!(measurements[0].result, (vec![1], vec![0, 1, 0], false));    // once, although the rule repeats it
}
struct Beacon { slot: u64, value: u64 }

#[test]
fn nodes_share_public_data_that_depends_on_the_seed() {
    struct Reader { values: Vec<u64> }
    impl Protocol for Reader {
        async fn receive(_: &Node<'_, Self>, _: NodeId, _: Self::Message) -> Option<Self::Message> { None }
        type Message = ();
        type Metrics = ();
    type Public = Beacon;
        fn describe(_: &()) -> (&'static str, u64) { ("", 0) }
        async fn step(node: &Node<'_, Self>) {
            assert_eq!(node.public().slot, (node.now() / 12.0) as u64, "updated before the nodes run");
            let value = node.public().value;
            node.state().values.push(value);
        }
        async fn start(node: &Node<'_, Self>) { assert_ne!(node.public().value, 0, "updated before the first start"); }
        fn update_public(beacon: &mut Beacon, now: f64, rng: &mut Rng) {
            let slot = (now / 12.0) as u64;
            if now == 0.0 || slot > beacon.slot { *beacon = Beacon { slot, value: rng.next() }; }
        }
    }
    #[derive(Clone)]
    struct Read;
    impl<A, U> Measure<Reader, A, U> for Read {
        type Result = Vec<u64>;
        fn measure(&mut self, net: &Network<Reader>, _: &mut [()], _: &A, _: &U) -> Vec<u64> {
            let first = net.state(0);
            assert_eq!(net.public().value, first.values[3]);
            assert!((0..net.nodes()).all(|i| net.state(i).values == first.values));
            first.values.clone()
        }
    }
    let runs = parallel(&[1, 1, 2], |&seed| {
        run(&Experiment {
            config: Config { seed, nodes: 5, attackers: 0.0, step: 6.0, measure_every: 24.0, duration: 24.0, threads: 1 },
            public: |_: &Config| Beacon { slot: 0, value: 0 },
            protocol: |_: &Config, _, _: &mut Rng| Reader { values: vec![] },
            outages: Never, attack: Silent, application: Never, measure: Read,
        }).remove(0).result
    });
    assert!(runs[0][0] == runs[0][1] && runs[0][1] != runs[0][2], "one value per slot");
    assert_eq!(runs[0], runs[1]);
    assert_ne!(runs[0], runs[2]);
}
#[test]
fn start_can_join_and_tell_the_first_time_from_a_return() {
    struct Join { entry_points: Vec<NodeId>, known: Vec<NodeId>, log: Vec<(f64, bool)> }
    impl Protocol for Join {
        type Message = ();
        type Metrics = ();
    type Public = ();
        fn describe(_: &()) -> (&'static str, u64) { ("join", 1) }
        async fn start(node: &Node<'_, Self>) {
            let (now, first) = (node.now(), node.state().known.is_empty());
            node.state().log.push((now, first));
            let entry_points = node.state().entry_points.clone();
            for entry in entry_points {
                if node.request(entry, ()).await.is_some() { node.state().known.push(entry); break; }
            }
        }
        async fn receive(_: &Node<'_, Self>, _: NodeId, _: ()) -> Option<()> { Some(()) }
        async fn step(node: &Node<'_, Self>) { assert!(!node.state().known.is_empty(), "start ran before the first step"); }
    }
    #[derive(Clone)]
    struct Read;
    impl<A, U> Measure<Join, A, U> for Read {
        type Result = (Vec<Vec<(f64, bool)>>, u64);
        fn measure(&mut self, net: &Network<Join>, _: &mut [()], _: &A, _: &U) -> Self::Result {
            let sent = net.traffic().counts.iter().filter(|c| c.0.cause == Cause::Upkeep).map(|c| c.1.messages).sum();
            ((0..3).map(|i| net.state(i).log.clone()).collect(), sent)
        }
    }
    let config = Config { seed: 1, nodes: 3, attackers: 0.0, step: 1.0, measure_every: 10.0, duration: 10.0, threads: 1 };
    let protocol = |config: &Config, id, _: &mut Rng| {
        let entry_points = config.honest_nodes().filter(|&entry| entry != id).collect();
        Join { entry_points, known: vec![], log: vec![] }
    };
    let measurements = run(&Experiment { config, public: |_: &Config| (), protocol, outages: OffOn, attack: Silent, application: Never, measure: Read });
    let once = vec![(0.0, true)];
    assert_eq!(measurements[0].result, (vec![once.clone(), vec![(0.0, true), (5.0, false)], once], 8));
}
#[test]
fn the_seed_decides_the_run_and_attacks_keep_the_conditions() {
    #[derive(Clone)]
    struct Ask;
    impl Attack<Probe> for Ask {
        async fn step(attacker: &Attacker<'_, Probe, Self>) { attacker.node.request(0, Msg::Ask).await; }
    }
    #[derive(Clone)]
    struct AskRandom;
    impl Application<Probe> for AskRandom {
        fn use_network(&mut self, net: &mut Network<Probe>) {
            for _ in 0..net.events(0.5) {
                let author = net.pick();
                net.call(author, |node| async move { node.request(1, Msg::Ask).await });
            }
        }
    }
    fn outcome<A: Attack<Probe>>(seed: u64, attack: A) -> (Vec<u64>, String) {
        let config = Config { seed, nodes: 20, attackers: 0.3, step: 1.0, measure_every: 10.0, duration: 50.0, threads: 1 };
        let protocol = |_: &Config, _, _: &mut Rng| Probe::default();
        let outages = RandomOutages::new(0.2, 10.0);
        let measurements = run(&Experiment { config, public: |_: &Config| (), protocol, outages, attack, application: AskRandom, measure: OnlyTraffic });
        (measurements.iter().map(|m| m.conditions).collect(), format!("{:?}", measurements.iter().map(|m| &m.result).collect::<Vec<_>>()))
    }
    let (first, again, other, silent) = (outcome(1, Ask), outcome(1, Ask), outcome(2, Ask), outcome(1, Silent));
    assert_eq!(first, again);
    assert_ne!(first.0, other.0);
    assert_eq!(first.0, silent.0);
    assert_ne!(first.1, silent.1);
}
