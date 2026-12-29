//! Simulates a peer-to-peer protocol from the code of one node.
use std::any::Any;
use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::ops::Range;

pub type NodeId = usize;
const MAX_NESTED: usize = 100;

/// The state of one node, and what it does.
pub trait Protocol: Sized {
    /// Requests and answers.
    type Message;
    /// What each node counts for the measurements. Outages don't change it.
    type Metrics: Default;
    /// What all nodes know without messages, such as a random beacon. Nodes can only read it.
    type Public;
    /// Name of the message type and its bytes on the wire.
    fn describe(message: &Self::Message) -> (&'static str, u64);
    /// Runs once before the first `start` and at the beginning of each later step.
    fn update_public(_public: &mut Self::Public, _now: f64, _rng: &mut Rng) {}
    /// Runs when the node comes online: before the first step, and after each outage.
    fn start(_node: &mut Node<Self>) {}
    /// Runs once per step while the node is online.
    fn step(node: &mut Node<Self>);
    /// Returns the answer, or `None` to stay silent.
    fn receive(node: &mut Node<Self>, from: NodeId, message: Self::Message) -> Option<Self::Message>;
    /// Runs right before the node goes offline. It can still send messages.
    fn stop(_node: &mut Node<Self>) {}
}

/// All attackers together: the fields are their shared memory.
pub trait Attack<P: Protocol>: Clone + 'static {
    /// Runs once for each attacker before the first step.
    fn start(_attacker: &mut Attacker<P, Self>) {}
    fn step(_attacker: &mut Attacker<P, Self>) {}
    fn receive(
        _attacker: &mut Attacker<P, Self>,
        _from: NodeId,
        _message: P::Message,
    ) -> Option<P::Message> {
        None
    }
}

/// Attackers that do nothing.
#[derive(Clone)]
pub struct Silent;
impl<P: Protocol> Attack<P> for Silent {}

/// The calls that users of the network make. `Never` makes none.
pub trait Application<P: Protocol>: Clone {
    fn use_network(&mut self, net: &mut Network<P>);
}
impl<P: Protocol> Application<P> for Never {
    fn use_network(&mut self, _net: &mut Network<P>) {}
}

/// Turns metrics, traffic and state into the result of one measurement period.
pub trait Measure<P: Protocol, A, U>: Clone {
    type Result;
    /// Runs at the end of each measurement period. `metrics` has one entry per node.
    fn measure(
        &mut self,
        net: &Network<P>,
        metrics: &mut [P::Metrics],
        attack: &A,
        application: &U,
    ) -> Self::Result;
}

/// Measures only the traffic of the whole network.
#[derive(Clone)]
pub struct OnlyTraffic;
impl<P: Protocol, A, U> Measure<P, A, U> for OnlyTraffic {
    type Result = Traffic;
    fn measure(&mut self, net: &Network<P>, _: &mut [P::Metrics], _: &A, _: &U) -> Traffic {
        net.traffic()
    }
}

pub enum Switch {
    Off(NodeId),
    On(NodeId),
}

/// Decides in each step which honest nodes go offline or come back.
pub trait Outages<P: Protocol>: Clone {
    fn step(&mut self, net: &Network<P>, rng: &mut Rng) -> Vec<Switch>;
}

#[derive(Clone)]
pub struct Never;
impl<P: Protocol> Outages<P> for Never {
    fn step(&mut self, _: &Network<P>, _: &mut Rng) -> Vec<Switch> {
        vec![]
    }
}

/// Independent outages with an average share of offline nodes and an average length.
#[derive(Clone)]
pub struct RandomOutages {
    share: f64,
    length: f64,
    started: bool,
}
impl RandomOutages {
    pub fn new(share: f64, length: f64) -> Self {
        assert!((0.0..1.0).contains(&share) && length > 0.0);
        RandomOutages { share, length, started: false }
    }
}
impl<P: Protocol> Outages<P> for RandomOutages {
    fn step(&mut self, net: &Network<P>, rng: &mut Rng) -> Vec<Switch> {
        let back = net.config.step / self.length;
        let leave = self.share / (1.0 - self.share) * back;
        assert!(back <= 1.0 && leave <= 1.0, "steps are too long for these outages");
        let first = !std::mem::replace(&mut self.started, true);
        let mut switches = vec![];
        for id in 0..net.nodes() {
            if net.is_online(id) {
                if rng.chance(if first { self.share } else { leave }) {
                    switches.push(Switch::Off(id));
                }
            } else if rng.chance(back) {
                switches.push(Switch::On(id));
            }
        }
        switches
    }
}

/// The general values of an experiment. Times are in seconds.
#[derive(Clone, Debug)]
pub struct Config {
    pub seed: u64,
    pub nodes: usize,
    /// Share of the nodes that attack. They have the highest numbers.
    pub attackers: f64,
    pub step: f64,
    pub measure_every: f64,
    pub duration: f64,
}
impl Config {
    pub fn all_nodes(&self) -> Range<NodeId> {
        0..self.nodes
    }
    pub fn honest_nodes(&self) -> Range<NodeId> {
        0..self.attacker_nodes().start
    }
    pub fn attacker_nodes(&self) -> Range<NodeId> {
        assert!((0.0..=1.0).contains(&self.attackers), "attackers is a share between 0 and 1");
        self.nodes - (self.nodes as f64 * self.attackers).round() as usize..self.nodes
    }
}

/// Everything that defines a run.
#[derive(Clone)]
pub struct Experiment<B, N, O, A, U, M> {
    pub config: Config,
    /// Creates the public data at the beginning of a run.
    pub public: B,
    /// Creates each node.
    pub protocol: N,
    pub outages: O,
    pub attack: A,
    pub application: U,
    pub measure: M,
}

/// Why a message was sent. Messages sent while answering count for the same cause.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Cause {
    Upkeep,
    Application,
    Attack,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Kind {
    pub message: &'static str,
    pub cause: Cause,
    pub from_attacker: bool,
}

#[derive(Clone, Copy, Default, PartialEq, Debug)]
pub struct Count {
    pub messages: u64,
    pub bytes: u64,
}

/// What the whole network sent in one measurement period.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Traffic {
    pub counts: BTreeMap<Kind, Count>,
    online_seconds: f64,
}

impl Traffic {
    fn rate(&self, fits: impl Fn(&Kind) -> bool) -> f64 {
        let honest = self.counts.iter().filter(|(k, _)| !k.from_attacker && fits(k));
        honest.map(|(_, c)| c.bytes).sum::<u64>() as f64 / self.online_seconds.max(1e-9)
    }
    /// Bytes that an honest node sends per second online, on average.
    pub fn bytes_per_second(&self, cause: Cause) -> f64 {
        self.rate(|k| k.cause == cause)
    }
    pub fn bytes_per_second_of(&self, message: &str) -> f64 {
        self.rate(|k| k.message == message)
    }
}

/// What `run` returns for each measurement period.
#[derive(Clone, Debug, PartialEq)]
pub struct Measurement<R> {
    /// End of the period.
    pub end: f64,
    /// Fingerprint of attackers, outages, events and picks.
    pub conditions: u64,
    /// What `measure` returned.
    pub result: R,
}

fn mix(x: u64) -> u64 {
    let x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    let x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

/// Random numbers that depend only on the seed, a name and numbers such as node and step.
#[derive(Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64, name: &str, keys: &[u64]) -> Self {
        let name = name.bytes().map(u64::from).chain([256]);
        Rng(name.chain(keys.iter().copied()).fold(mix(!seed), |h, k| {
            mix(h ^ mix(k.wrapping_add(0x9e3779b97f4a7c15)))
        }))
    }
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        mix(self.0)
    }
    pub fn below(&mut self, n: usize) -> usize {
        ((self.next() as u128 * n as u128) >> 64) as usize
    }
    pub fn chance(&mut self, p: f64) -> bool {
        ((self.next() >> 11) as f64) < p * (1u64 << 53) as f64
    }
}

fn shuffled(n: usize, rng: &mut Rng) -> Vec<NodeId> {
    let mut nodes: Vec<NodeId> = (0..n).collect();
    (1..n).rev().for_each(|i| nodes.swap(i, rng.below(i + 1)));
    nodes
}

/// The whole network, as applications, measurements and rules see it.
pub struct Network<P: Protocol> {
    config: Config,
    public: P::Public,
    nodes: Vec<P>,
    online: Vec<bool>,
    shared: Box<dyn Any>,
    attack_step: fn(Node<P>),
    #[allow(clippy::type_complexity)]
    attack_receive: fn(Node<P>, NodeId, P::Message) -> Option<P::Message>,
    steps: u64,
    cause: Cause,
    nested: usize,
    rngs: Vec<Rng>,
    use_rng: Rng,
    metrics: Vec<P::Metrics>,
    traffic: Vec<Vec<(Kind, Count)>>,
    online_seconds: f64,
    conditions: u64,
}

impl<P: Protocol> Network<P> {
    pub fn config(&self) -> &Config {
        &self.config
    }
    pub fn now(&self) -> f64 {
        self.steps as f64 * self.config.step
    }
    pub fn nodes(&self) -> usize {
        self.nodes.len()
    }
    pub fn public(&self) -> &P::Public {
        &self.public
    }
    pub fn state(&self, id: NodeId) -> &P {
        &self.nodes[id]
    }
    pub fn is_online(&self, id: NodeId) -> bool {
        self.online[id]
    }
    pub fn is_attacker(&self, id: NodeId) -> bool {
        self.config.attacker_nodes().contains(&id)
    }
    pub fn honest_online(&self) -> Vec<NodeId> {
        self.config.honest_nodes().filter(|&i| self.online[i]).collect()
    }
    /// Acts as the user of a node.
    pub fn node(&mut self, id: NodeId) -> Node<'_, P> {
        assert!(self.online[id], "node {id} is offline");
        self.act_as(id, Cause::Application)
    }
    /// How many random events happen in this step.
    pub fn events(&mut self, per_second: f64) -> usize {
        let expected = per_second * self.config.step;
        let events = expected as usize + usize::from(self.use_rng.chance(expected.fract()));
        self.note([2, events, 0]);
        events
    }
    /// A random honest online node.
    pub fn pick(&mut self) -> NodeId {
        let honest = self.config.honest_nodes().len();
        let id = (0..100 * honest)
            .map(|_| self.use_rng.below(honest))
            .find(|&i| self.online[i])
            .expect("no honest node is online");
        self.note([3, id, 0]);
        id
    }
    /// What the whole network sent in this measurement period.
    pub fn traffic(&self) -> Traffic {
        let mut traffic = Traffic { online_seconds: self.online_seconds, ..Traffic::default() };
        for (kind, count) in self.traffic.iter().flatten() {
            let total = traffic.counts.entry(*kind).or_default();
            total.messages += count.messages;
            total.bytes += count.bytes;
        }
        traffic
    }
    /// What one node sent in this measurement period.
    pub fn traffic_of(&self, id: NodeId) -> &[(Kind, Count)] {
        &self.traffic[id]
    }
    fn act_as(&mut self, id: NodeId, cause: Cause) -> Node<'_, P> {
        self.cause = cause;
        Node { id, net: self }
    }
    fn count(&mut self, sender: NodeId, message: &P::Message) {
        let (message, bytes) = P::describe(message);
        let kind = Kind { message, cause: self.cause, from_attacker: self.is_attacker(sender) };
        let counts = &mut self.traffic[sender];
        let i = counts.iter().position(|(k, _)| *k == kind).unwrap_or_else(|| {
            counts.push((kind, Count::default()));
            counts.len() - 1
        });
        counts[i].1.messages += 1;
        counts[i].1.bytes += bytes;
    }
    fn note(&mut self, values: [usize; 3]) {
        self.conditions =
            values.iter().fold(self.conditions, |h, &v| mix(h ^ mix(v as u64 + 1)));
    }
}

/// One node while it runs: all that a protocol can see and do. It reaches its own state with `state`, and others only with `request`.
pub struct Node<'a, P: Protocol> {
    pub id: NodeId,
    net: &'a mut Network<P>,
}

impl<P: Protocol> Node<'_, P> {
    pub fn state(&mut self) -> &mut P {
        &mut self.net.nodes[self.id]
    }
    pub fn public(&self) -> &P::Public {
        &self.net.public
    }
    /// What this node counts for the measurements.
    pub fn metrics(&mut self) -> &mut P::Metrics {
        &mut self.net.metrics[self.id]
    }
    pub fn rng(&mut self) -> &mut Rng {
        &mut self.net.rngs[self.id]
    }
    pub fn now(&self) -> f64 {
        self.net.now()
    }
    pub fn nodes(&self) -> usize {
        self.net.nodes()
    }
    /// Sends a message and returns the answer. Others may send to this node meanwhile.
    pub fn request(&mut self, to: NodeId, message: P::Message) -> Option<P::Message> {
        let (from, net) = (self.id, &mut *self.net);
        net.count(from, &message);
        if !net.online[to] {
            return None;
        }
        assert!(net.nested < MAX_NESTED, "more than {MAX_NESTED} nested requests");
        net.nested += 1;
        let answer = if net.is_attacker(to) {
            (net.attack_receive)(Node { id: to, net }, from, message)
        } else {
            P::receive(&mut Node { id: to, net }, from, message)
        };
        self.net.nested -= 1;
        if let Some(answer) = &answer {
            self.net.count(to, answer);
        }
        answer
    }
}

/// A node that attacks. It has what `node` has, and knows more.
pub struct Attacker<'a, P: Protocol, A> {
    pub node: Node<'a, P>,
    attack: PhantomData<A>,
}

impl<P: Protocol, A: Attack<P>> Attacker<'_, P, A> {
    /// The memory of all attackers.
    pub fn shared(&mut self) -> &mut A {
        self.node.net.shared.downcast_mut().expect("run stores a value of this type")
    }
    /// Tells which nodes attack.
    pub fn config(&self) -> &Config {
        &self.node.net.config
    }
}

fn whole(length: f64, part: f64, what: &str) -> u64 {
    let n = (length / part).round();
    assert!(n >= 1.0 && (n * part - length).abs() < 1e-6 * length, "{what}");
    n as u64
}

/// Runs one simulation.
pub fn run<
    P: Protocol,
    O: Outages<P>,
    A: Attack<P>,
    U: Application<P>,
    M: Measure<P, A, U>,
>(
    experiment: &Experiment<impl Fn(&Config) -> P::Public, impl Fn(&Config, NodeId, &mut Rng) -> P, O, A, U, M>,
) -> Vec<Measurement<M::Result>> {
    let s = &experiment.config;
    let (attack, mut application) = (experiment.attack.clone(), experiment.application.clone());
    let mut measure = experiment.measure.clone();
    let (n, seed) = (s.nodes, s.seed);
    let period = whole(s.measure_every, s.step, "a measurement period is a whole number of steps");
    let periods = whole(s.duration, s.measure_every, "a run is a whole number of periods");
    let mut outages = experiment.outages.clone();
    let each = |name| move |i: NodeId| Rng::new(seed, name, &[i as u64]);
    let public_rng = |step| Rng::new(seed, "public", &[step]);
    let mut public = (experiment.public)(s);
    P::update_public(&mut public, 0.0, &mut public_rng(0));
    let mut net = Network {
        config: s.clone(),
        public,
        nodes: (0..n).map(|i| (experiment.protocol)(s, i, &mut each("new node")(i))).collect(),
        online: vec![true; n],
        shared: Box::new(attack),
        attack_step: |node| A::step(&mut Attacker { node, attack: PhantomData }),
        attack_receive: |node, from, message| {
            A::receive(&mut Attacker { node, attack: PhantomData }, from, message)
        },
        steps: 0,
        cause: Cause::Upkeep,
        nested: 0,
        rngs: (0..n).map(each("node")).collect(),
        use_rng: Rng::new(seed, "experiment", &[]),
        metrics: (0..n).map(|_| P::Metrics::default()).collect(),
        traffic: vec![vec![]; n],
        online_seconds: 0.0,
        conditions: 0,
    };
    net.note([0, s.attacker_nodes().len(), 0]);
    for id in s.attacker_nodes() {
        A::start(&mut Attacker { node: net.act_as(id, Cause::Attack), attack: PhantomData });
    }
    for id in shuffled(s.honest_nodes().len(), &mut Rng::new(seed, "start", &[])) {
        P::start(&mut net.act_as(id, Cause::Upkeep));
    }
    let mut measurements = vec![];
    for step in 0..period * periods {
        net.steps = step;
        if step > 0 {
            let now = net.now();
            P::update_public(&mut net.public, now, &mut public_rng(step));
        }
        for switch in outages.step(&net, &mut Rng::new(seed, "outages", &[step])) {
            let (id, on) = match switch {
                Switch::Off(id) => (id, false),
                Switch::On(id) => (id, true),
            };
            // Attackers stay online. One that wants to look offline stays silent.
            if net.is_attacker(id) || net.online[id] == on {
                continue;
            }
            net.note([1, id, on as usize]);
            if !on {
                P::stop(&mut net.act_as(id, Cause::Upkeep));
            }
            net.online[id] = on;
            if on {
                P::start(&mut net.act_as(id, Cause::Upkeep));
            }
        }
        for id in shuffled(n, &mut Rng::new(seed, "order", &[step])) {
            if !net.online[id] {
                continue;
            }
            if net.is_attacker(id) {
                (net.attack_step)(net.act_as(id, Cause::Attack));
            } else {
                net.online_seconds += s.step;
                P::step(&mut net.act_as(id, Cause::Upkeep));
            }
        }
        application.use_network(&mut net);
        if (step + 1) % period == 0 {
            let mut metrics = std::mem::take(&mut net.metrics);
            let attack = net.shared.downcast_ref::<A>().expect("run stores a value of this type");
            let result = measure.measure(&net, &mut metrics, attack, &application);
            net.metrics = metrics;
            let conditions = std::mem::take(&mut net.conditions);
            measurements.push(Measurement { end: (step + 1) as f64 * s.step, conditions, result });
            net.traffic.iter_mut().for_each(Vec::clear);
            net.online_seconds = 0.0;
        }
    }
    measurements
}

/// Runs `run` for every item on its own thread and returns the results in order.
pub fn parallel<T: Sync, R: Send>(items: &[T], run: impl Fn(&T) -> R + Sync) -> Vec<R> {
    std::thread::scope(|scope| {
        let threads: Vec<_> = items.iter().map(|item| scope.spawn(|| run(item))).collect();
        threads.into_iter().map(|t| t.join().expect("a run failed")).collect()
    })
}
