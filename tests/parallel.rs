//! The number of threads must never change the result of a run.
use peerlab::*;
use std::future::Future;
use std::sync::mpsc::channel;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Msg { Value(u64), Forward(NodeId, u64), Quiet(u64) }

/// Mixes everything a node sees into `hash`, so that any other order gives another state.
#[derive(Clone, Debug, PartialEq)]
struct Mixer { hash: u64, slow: bool }

fn mix_in(node: &Node<'_, Mixer>, values: [u64; 3]) -> u64 {
    let random = node.rng().next();
    if node.state().slow {
        // Makes the threads take the nodes in another order in every run.
        for _ in 0..random % 3 { std::thread::yield_now(); }
    }
    let hash = Rng::new(node.state().hash, "mix", &[values[0], values[1], values[2], random]).next();
    node.state().hash = hash;
    let mut metrics = node.metrics();
    *metrics = metrics.rotate_left(5) ^ hash;
    hash
}

impl Protocol for Mixer {
    type Message = Msg;
    type Metrics = u64;
    type Public = u64;
    fn describe(m: &Msg) -> (&'static str, u64) {
        match m { Msg::Value(_) => ("value", 10), Msg::Forward(..) => ("forward", 20), Msg::Quiet(_) => ("quiet", 5) }
    }
    fn update_public(public: &mut u64, _: f64, rng: &mut Rng) { *public = rng.next(); }
    async fn start(node: &Node<'_, Self>) {
        let answer = node.request(0, Msg::Value(1)).await;
        mix_in(node, [1, 0, matches!(answer, Some(Msg::Value(_))) as u64]);
    }
    async fn stop(node: &Node<'_, Self>) {
        node.send(1, Msg::Quiet(2));
        mix_in(node, [2, 0, 0]);
    }
    async fn step(node: &Node<'_, Self>) {
        let hash = mix_in(node, [3, *node.public(), node.now() as u64]);
        let n = node.nodes();
        let any = |salt: u64| Rng::new(hash, "peer", &[salt]).below(n);
        node.send(any(1) % 3, Msg::Quiet(hash));             // many senders, few targets
        node.request(node.id, Msg::Value(hash)).await;       // a message to itself
        node.request(any(2), Msg::Forward(node.id, hash)).await;         // comes back to this node
        let answers = node.request_all((3..6).map(|i| (any(i), Msg::Value(i)))).await;
        for (i, answer) in answers.into_iter().enumerate() {
            let Some(Msg::Value(value)) = answer else { continue };
            mix_in(node, [4, i as u64, value]);
        }
    }
    async fn receive(node: &Node<'_, Self>, from: NodeId, message: Msg) -> Option<Msg> {
        match message {
            Msg::Quiet(value) => { mix_in(node, [5, from as u64, value]); None }
            Msg::Value(value) => Some(Msg::Value(mix_in(node, [6, from as u64, value]))),
            Msg::Forward(to, value) => {
                mix_in(node, [7, from as u64, value]);
                let answer = node.request(to, Msg::Value(value)).await;
                mix_in(node, [8, to as u64, answer.is_some() as u64]);
                answer
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Memory(u64);
impl Attack<Mixer> for Memory {
    async fn start(attacker: &Attacker<'_, Mixer, Self>) {
        let (id, before) = (attacker.node.id as u64, attacker.shared().0);
        attacker.change_shared(move |all| all.0 = Rng::new(all.0, "start", &[id]).next());
        assert_eq!(attacker.shared().0, before, "changes come at the end of the round");
        attacker.node.request(attacker.node.id, Msg::Value(id)).await;
        assert_ne!(attacker.shared().0, before);
    }
    async fn step(attacker: &Attacker<'_, Mixer, Self>) {
        let (id, seen) = (attacker.node.id as u64, attacker.shared().0);
        attacker.change_shared(move |all| all.0 = Rng::new(all.0, "step", &[id, seen]).next());
        Mixer::step(&attacker.node).await;
    }
    async fn receive(attacker: &Attacker<'_, Mixer, Self>, from: NodeId, m: Msg) -> Option<Msg> {
        let (id, seen) = (attacker.node.id as u64, attacker.shared().0);
        attacker.change_shared(move |all| all.0 = Rng::new(all.0, "receive", &[id, from as u64, seen]).next());
        Mixer::receive(&attacker.node, from, m).await
    }
}

#[derive(Clone)]
struct Users(Vec<Option<Msg>>);
impl Application<Mixer> for Users {
    fn use_network(&mut self, net: &mut Network<Mixer>) {
        let mut calls: Vec<_> = (0..net.events(3.0)).map(|i| (net.pick(), i as u64)).collect();
        calls.push((net.pick(), 99));
        calls.push(*calls.last().unwrap());                  // the same node twice
        self.0 = net.call_all(calls, |node, value| async move {
            node.request(value as usize % node.nodes(), Msg::Forward(node.id, value)).await
        });
    }
}

#[derive(Clone)]
struct Everything;
type State = (Vec<Mixer>, Vec<u64>, Vec<Vec<(Kind, Count)>>, Memory, Vec<Option<Msg>>, Traffic);
impl Measure<Mixer, Memory, Users> for Everything {
    type Result = State;
    fn measure(&mut self, net: &Network<Mixer>, metrics: &mut [u64], attack: &Memory, users: &Users) -> State {
        let states = (0..net.nodes()).map(|i| Mixer { slow: false, ..net.state(i).clone() }).collect();
        let traffic = (0..net.nodes()).map(|i| net.traffic_of(i)).collect();
        (states, metrics.to_vec(), traffic, attack.clone(), users.0.clone(), net.traffic())
    }
}

fn mixed(nodes: usize, threads: usize, slow: bool) -> Vec<Measurement<State>> {
    run(&Experiment {
        config: Config { seed: 7, nodes, attackers: 0.3, step: 1.0, measure_every: 2.0, duration: 6.0, threads },
        public: |_: &Config| 0,
        protocol: |_: &Config, id, _: &mut Rng| Mixer { hash: id as u64, slow },
        outages: RandomOutages::new(0.2, 3.0),
        attack: Memory(0),
        application: Users(vec![]),
        measure: Everything,
    })
}
#[test]
fn the_number_of_threads_changes_nothing() {
    for nodes in [3, 300, 2000] {
        let expected = mixed(nodes, 1, false);
        for threads in [2, 3, 7, 16, 64] {
            assert!(mixed(nodes, threads, false) == expected, "{nodes} nodes, {threads} threads");
        }
    }
}
#[test]
fn slow_and_fast_nodes_change_nothing() {
    let expected = mixed(1500, 1, false);
    for _ in 0..5 { assert!(mixed(1500, 8, true) == expected); }
}

/// In every step all nodes ask node 0, which only answers the first one. The first one of the
/// second round is counted too.
struct Race { asked: Vec<NodeId>, first: Vec<NodeId> }
impl Protocol for Race {
    type Message = ();
    type Metrics = ();
    type Public = ();
    fn describe(_: &()) -> (&'static str, u64) { ("ask", 1) }
    async fn step(node: &Node<'_, Self>) {
        node.request(0, ()).await;
        node.request(0, ()).await;
    }
    async fn receive(node: &Node<'_, Self>, from: NodeId, _: ()) -> Option<()> {
        let nodes = node.nodes();
        let mut state = node.state();
        if state.asked.len().is_multiple_of(nodes) { state.first.push(from); }
        state.asked.push(from);
        Some(())
    }
}
#[derive(Clone)]
struct ReadFirst;
impl<A, U> Measure<Race, A, U> for ReadFirst {
    type Result = Vec<NodeId>;
    fn measure(&mut self, net: &Network<Race>, _: &mut [()], _: &A, _: &U) -> Vec<NodeId> { net.state(0).first.clone() }
}
#[derive(Clone)]
struct Honest;
impl Attack<Race> for Honest {
    async fn step(attacker: &Attacker<'_, Race, Self>) { Race::step(&attacker.node).await }
}
#[test]
fn no_node_is_favored() {
    let measurements = run(&Experiment {
        config: Config { seed: 3, nodes: 10, attackers: 0.3, step: 1.0, measure_every: 5000.0, duration: 5000.0, threads: 1 },
        public: |_: &Config| (),
        protocol: |_: &Config, _, _: &mut Rng| Race { asked: vec![], first: vec![] },
        outages: Never, attack: Honest, application: Never, measure: ReadFirst,
    });
    let first = &measurements[0].result;
    assert_eq!(first.len(), 10_000);
    for id in 0..10 {
        let wins = first.iter().filter(|&&f| f == id).count();
        assert!((850..1150).contains(&wins), "node {id} was first {wins} times");
    }
    let twice = first.chunks(2).filter(|f| f[0] == f[1]).count();
    assert!((400..600).contains(&twice), "the same node was first in both rounds {twice} times");
}

struct Fails;
impl Protocol for Fails {
    type Message = ();
    type Metrics = ();
    type Public = ();
    fn describe(_: &()) -> (&'static str, u64) { ("ask", 1) }
    async fn step(node: &Node<'_, Self>) { node.request((node.id + 1) % node.nodes(), ()).await; }
    async fn receive(node: &Node<'_, Self>, _: NodeId, _: ()) -> Option<()> {
        let _state = node.state();
        assert!(node.id != 1234, "node 1234 fails");
        None
    }
}
#[test]
fn a_panic_ends_the_run_on_all_threads() {
    let (sender, receiver) = channel();
    std::thread::spawn(move || {
        let result = std::panic::catch_unwind(|| run(&Experiment {
            config: Config { seed: 1, nodes: 5000, attackers: 0.0, step: 1.0, measure_every: 1.0, duration: 1.0, threads: 8 },
            public: |_: &Config| (),
            protocol: |_: &Config, _, _: &mut Rng| Fails,
            outages: Never, attack: Silent, application: Never, measure: OnlyTraffic,
        }));
        sender.send(result.err().and_then(|panic| panic.downcast_ref::<&str>().map(|m| m.to_string()))).unwrap();
    });
    let message = receiver.recv_timeout(Duration::from_secs(20)).expect("the run hangs");
    assert_eq!(message.as_deref(), Some("node 1234 fails"));
}

struct Waits;
impl Protocol for Waits {
    type Message = ();
    type Metrics = ();
    type Public = ();
    fn describe(_: &()) -> (&'static str, u64) { ("ask", 1) }
    async fn step(_: &Node<'_, Self>) { std::future::pending().await }
    async fn receive(_: &Node<'_, Self>, _: NodeId, _: ()) -> Option<()> { None }
}
#[test]
#[should_panic(expected = "waits for something")]
fn waiting_for_anything_but_an_answer_fails() {
    run(&Experiment {
        config: Config { seed: 1, nodes: 2, attackers: 0.0, step: 1.0, measure_every: 1.0, duration: 1.0, threads: 1 },
        public: |_: &Config| (),
        protocol: |_: &Config, _, _: &mut Rng| Waits,
        outages: Never, attack: Silent, application: Never, measure: OnlyTraffic,
    });
}

/// All nodes ask nodes 0 and 1, which note who comes first.
struct TwoRaces { step: f64, first: Vec<NodeId> }
impl Protocol for TwoRaces {
    type Message = ();
    type Metrics = ();
    type Public = ();
    fn describe(_: &()) -> (&'static str, u64) { ("ask", 1) }
    async fn step(node: &Node<'_, Self>) { node.request_all([(0, ()), (1, ())]).await; }
    async fn receive(node: &Node<'_, Self>, from: NodeId, _: ()) -> Option<()> {
        let mut state = node.state();
        if state.step != node.now() { state.step = node.now(); state.first.push(from); }
        None
    }
}
#[derive(Clone)]
struct SameWinner;
impl<A, U> Measure<TwoRaces, A, U> for SameWinner {
    type Result = usize;
    fn measure(&mut self, net: &Network<TwoRaces>, _: &mut [()], _: &A, _: &U) -> usize {
        let (a, b) = (net.state(0), net.state(1));
        a.first.iter().zip(&b.first).filter(|(a, b)| a == b).count()
    }
}
#[test]
fn each_receiver_has_its_own_order() {
    let same = run(&Experiment {
        config: Config { seed: 3, nodes: 10, attackers: 0.0, step: 1.0, measure_every: 5000.0, duration: 5000.0, threads: 1 },
        public: |_: &Config| (),
        protocol: |_: &Config, _, _: &mut Rng| TwoRaces { step: -1.0, first: vec![] },
        outages: Never, attack: Silent, application: Never, measure: SameWinner,
    })[0].result;
    assert!((400..600).contains(&same), "both nodes had the same first sender {same} times");
}

#[test]
fn runs_with_threads_can_run_in_parallel() {
    let expected = mixed(1500, 1, false);
    for result in parallel(&[3, 3, 3, 3], |&threads| mixed(1500, threads, true)) { assert!(result == expected); }
}

/// Node 0 waits for only one of two requests, and then asks again.
struct Hasty { answers: Vec<Option<u64>> }
impl Protocol for Hasty {
    type Message = u64;
    type Metrics = ();
    type Public = ();
    fn describe(_: &u64) -> (&'static str, u64) { ("number", 1) }
    async fn step(node: &Node<'_, Self>) {
        if node.id != 0 { return; }
        {
            let mut slow = std::pin::pin!(node.request(1, 2));
            let mut fast = std::pin::pin!(node.request(2, 0));
            let first = std::future::poll_fn(|context| {
                assert!(slow.as_mut().poll(context).is_pending());
                fast.as_mut().poll(context)
            });
            let answer = first.await;
            node.state().answers.push(answer);
        }
        let answers = node.request_all([(1, 1), (3, 0), (2, 0)]).await;
        node.state().answers.extend(answers);
    }
    async fn receive(node: &Node<'_, Self>, _: NodeId, hops: u64) -> Option<u64> {
        if hops > 0 { node.request(2, hops - 1).await; }
        Some(10 * node.id as u64 + hops)
    }
}
#[derive(Clone)]
struct NodeThreeLeaves;
impl Outages<Hasty> for NodeThreeLeaves {
    fn step(&mut self, _: &Network<Hasty>, _: &mut Rng) -> Vec<Switch> { vec![Switch::Off(3)] }
}
#[derive(Clone)]
struct ReadAnswers;
impl<A, U> Measure<Hasty, A, U> for ReadAnswers {
    type Result = Vec<Option<u64>>;
    fn measure(&mut self, net: &Network<Hasty>, _: &mut [()], _: &A, _: &U) -> Self::Result { net.state(0).answers.clone() }
}
#[test]
fn late_answers_are_ignored_and_answers_keep_their_order() {
    let answers = run(&Experiment {
        config: Config { seed: 1, nodes: 4, attackers: 0.0, step: 1.0, measure_every: 1.0, duration: 1.0, threads: 1 },
        public: |_: &Config| (),
        protocol: |_: &Config, _, _: &mut Rng| Hasty { answers: vec![] },
        outages: NodeThreeLeaves, attack: Silent, application: Never, measure: ReadAnswers,
    });
    assert_eq!(answers[0].result, [Some(20), Some(11), None, Some(20)]);
}

#[derive(Clone)]
struct SwitchTwice;
impl Outages<Waits> for SwitchTwice {
    fn step(&mut self, _: &Network<Waits>, _: &mut Rng) -> Vec<Switch> { vec![Switch::Off(0), Switch::On(0)] }
}
#[test]
#[should_panic(expected = "node 0 switches twice")]
fn a_node_switches_once_per_step() {
    run(&Experiment {
        config: Config { seed: 1, nodes: 2, attackers: 0.0, step: 1.0, measure_every: 1.0, duration: 1.0, threads: 1 },
        public: |_: &Config| (),
        protocol: |_: &Config, _, _: &mut Rng| Waits,
        outages: SwitchTwice, attack: Silent, application: Never, measure: OnlyTraffic,
    });
}

/// Node 0 ends its step without waiting for node 1. Its next task then gets the same place.
struct Leaver { answer: Option<u64> }
impl Protocol for Leaver {
    type Message = u64;
    type Metrics = ();
    type Public = ();
    fn describe(_: &u64) -> (&'static str, u64) { ("number", 1) }
    async fn step(node: &Node<'_, Self>) {
        if node.id == 0 {
            let mut slow = std::pin::pin!(node.request(1, 1));
            std::future::poll_fn(|context| {
                assert!(slow.as_mut().poll(context).is_pending());
                std::task::Poll::Ready(())
            }).await;
        }
        if node.id == 2 {
            let answer = node.request(0, 99).await;
            node.state().answer = answer;
        }
    }
    async fn receive(node: &Node<'_, Self>, _: NodeId, hops: u64) -> Option<u64> {
        if hops == 99 { return node.request(3, 5).await; }
        if hops > 0 { node.request(4, hops - 1).await; }
        Some(10 * node.id as u64 + hops)
    }
}
#[derive(Clone)]
struct ReadAnswer;
impl<A, U> Measure<Leaver, A, U> for ReadAnswer {
    type Result = Option<u64>;
    fn measure(&mut self, net: &Network<Leaver>, _: &mut [()], _: &A, _: &U) -> Option<u64> { net.state(2).answer }
}
#[test]
fn a_late_answer_does_not_reach_a_new_task() {
    let answers = run(&Experiment {
        config: Config { seed: 1, nodes: 5, attackers: 0.0, step: 1.0, measure_every: 1.0, duration: 1.0, threads: 1 },
        public: |_: &Config| (),
        protocol: |_: &Config, _, _: &mut Rng| Leaver { answer: None },
        outages: Never, attack: Silent, application: Never, measure: ReadAnswer,
    });
    assert_eq!(answers[0].result, Some(35));
}

/// Compiles only if the value isn't `Send`, so tasks can't hold it across an `.await`.
trait NotSend<Unclear> { fn is_not_send(&self) {} }
impl<T> NotSend<()> for T {}
impl<T: Send> NotSend<u8> for T {}

/// Adds one to each number.
struct Echo;
impl Protocol for Echo {
    type Message = u64;
    type Metrics = ();
    type Public = ();
    fn describe(_: &u64) -> (&'static str, u64) { ("number", 1) }
    async fn step(node: &Node<'_, Self>) {
        NotSend::is_not_send(&node.state());
        NotSend::is_not_send(&node.metrics());
        NotSend::is_not_send(&node.rng());
    }
    async fn receive(_: &Node<'_, Self>, _: NodeId, number: u64) -> Option<u64> { Some(number + 1) }
}
#[derive(Clone)]
struct Idle;
impl Attack<Echo> for Idle {
    async fn step(attacker: &Attacker<'_, Echo, Self>) { NotSend::is_not_send(&attacker.shared()); }
}
#[derive(Clone)]
struct ManyCalls;
impl Application<Echo> for ManyCalls {
    fn use_network(&mut self, net: &mut Network<Echo>) {
        let answers = net.call_all((0..1000).map(|i| (0, i)), |node, i| async move {
            let numbers = [i; 8];
            let last = &numbers[7];              // the task points into itself while it waits
            let answer = node.request(1, i).await;
            (*last, answer)
        });
        for (i, answer) in (0..).zip(answers) { assert_eq!(answer, (i, Some(i + 1))); }
    }
}
fn echo(outages: impl Outages<Echo>) {
    run(&Experiment {
        config: Config { seed: 1, nodes: 3, attackers: 0.3, step: 1.0, measure_every: 1.0, duration: 1.0, threads: 1 },
        public: |_: &Config| (),
        protocol: |_: &Config, _, _: &mut Rng| Echo,
        outages, attack: Idle, application: ManyCalls, measure: OnlyTraffic,
    });
}
#[test]
fn a_node_can_wait_in_many_tasks() { echo(Never) }

#[derive(Clone)]
struct SwitchUnknown;
impl Outages<Echo> for SwitchUnknown {
    fn step(&mut self, net: &Network<Echo>, _: &mut Rng) -> Vec<Switch> {
        assert!(net.is_attacker(2) && !net.is_attacker(3));
        vec![Switch::Off(3)]
    }
}
#[test]
#[should_panic(expected = "out of bounds")]
fn outages_of_unknown_nodes_fail() { echo(SwitchUnknown) }
