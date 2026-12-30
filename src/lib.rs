//! Simulates a peer-to-peer protocol from the code of one node.
mod engine;
mod save;

pub use save::run_to;

use engine::{own, run_tasks, Engine, Job, Start, Task};
use atomic_refcell::AtomicRefCell;
use rayon::prelude::*;
use serde::Serialize;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::Future;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut, Range};
use std::sync::{Arc, Mutex};

pub type NodeId = usize;
const MAX_NESTED: u16 = 100;

/// The state of one node, and what it does.
pub trait Protocol: Sized + Send + Sync + 'static {
    /// Requests and answers.
    type Message: Send + Sync + 'static;
    /// What each node counts for the measurements. Outages don't change it.
    type Metrics: Default + Send + Sync;
    /// What all nodes know without messages, such as a random beacon. Nodes can only read it.
    type Public: Send + Sync;
    /// Name of the message type and its bytes on the wire.
    fn describe(message: &Self::Message) -> (&'static str, u64);
    /// Runs once before the first `start` and at the beginning of each later step.
    fn update_public(_public: &mut Self::Public, _now: f64, _rng: &mut Rng) {}
    /// Runs when the node comes online: before the first step, and after each outage.
    fn start(_node: &Node<'_, Self>) -> impl Future<Output = ()> + Send {
        async {}
    }
    /// Runs once per step while the node is online.
    fn step(node: &Node<'_, Self>) -> impl Future<Output = ()> + Send;
    /// Returns the answer, or `None` to stay silent.
    fn receive(
        node: &Node<'_, Self>,
        from: NodeId,
        message: Self::Message,
    ) -> impl Future<Output = Option<Self::Message>> + Send;
    /// Runs right before the node goes offline. It can still send messages.
    fn stop(_node: &Node<'_, Self>) -> impl Future<Output = ()> + Send {
        async {}
    }
}

/// All attackers together: the fields are their shared memory.
pub trait Attack<P: Protocol>: Clone + Send + Sync + 'static {
    /// Runs once for each attacker before the first step.
    fn start(_attacker: &Attacker<'_, P, Self>) -> impl Future<Output = ()> + Send {
        async {}
    }
    fn step(_attacker: &Attacker<'_, P, Self>) -> impl Future<Output = ()> + Send {
        async {}
    }
    fn receive(
        _attacker: &Attacker<'_, P, Self>,
        _from: NodeId,
        _message: P::Message,
    ) -> impl Future<Output = Option<P::Message>> + Send {
        async { None }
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

/// Decides in each step which honest nodes go offline or come back, with at most one switch per node.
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
#[derive(Clone, Debug, Serialize)]
pub struct Config {
    pub seed: u64,
    pub nodes: usize,
    /// Share of the nodes that attack. They have the highest numbers.
    pub attackers: f64,
    pub step: f64,
    pub measure_every: f64,
    pub duration: f64,
    /// How many threads one run uses. The result is the same for every number.
    #[serde(skip)]
    pub threads: usize,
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
    /// Checks the values, and returns the steps per measurement period and the number of periods.
    fn periods(&self) -> (u64, u64) {
        self.attacker_nodes();
        assert!(self.nodes < u32::MAX as usize, "too many nodes");
        assert!(self.threads > 0, "a run needs at least one thread");
        (
            whole(self.measure_every, self.step, "a measurement period is a whole number of steps"),
            whole(self.duration, self.measure_every, "a run is a whole number of periods"),
        )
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
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Cause {
    Upkeep,
    Application,
    Attack,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Serialize)]
pub struct Kind {
    pub message: &'static str,
    pub cause: Cause,
    pub from_attacker: bool,
}

#[derive(Clone, Copy, Default, PartialEq, Debug, Serialize)]
pub struct Count {
    pub messages: u64,
    pub bytes: u64,
}

/// What the whole network sent in one measurement period.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Traffic {
    #[serde(serialize_with = "save::counts")]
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

/// The whole network, as applications, measurements and rules see it.
pub struct Network<P: Protocol> {
    config: Config,
    public: P::Public,
    nodes: Vec<Slot<P>>,
    online: Vec<bool>,
    first_attacker: NodeId,
    attack: Arc<dyn AnyAttack<P>>,
    engine: Engine<P::Message>,
    order_seed: u64,
    steps: u64,
    use_rng: Rng,
    online_seconds: f64,
    conditions: u64,
}

/// What belongs to one node. The locks are always free: only one thread runs a node at a time.
struct Slot<P: Protocol> {
    state: AtomicRefCell<P>,
    metrics: AtomicRefCell<P::Metrics>,
    rng: AtomicRefCell<Rng>,
    traffic: AtomicRefCell<Vec<(Kind, Count)>>,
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
    pub fn state(&self, id: NodeId) -> impl Deref<Target = P> + '_ {
        self.nodes[id].state.try_borrow().expect("nothing changes the state now")
    }
    pub fn is_online(&self, id: NodeId) -> bool {
        self.online[id]
    }
    pub fn is_attacker(&self, id: NodeId) -> bool {
        (self.first_attacker..self.nodes.len()).contains(&id)
    }
    pub fn honest_online(&self) -> Vec<NodeId> {
        self.config.honest_nodes().filter(|&i| self.online[i]).collect()
    }
    /// Acts as the user of an online node, and returns what `action` returns.
    pub fn call<'a, R: Send + 'a, F: Future<Output = R> + Send + 'a>(
        &'a mut self,
        id: NodeId,
        action: impl FnOnce(Node<'a, P>) -> F + Send,
    ) -> R {
        self.call_all([(id, action)], |node, action| action(node)).remove(0)
    }
    /// Runs `action` for all entries at the same time. The results have the same order.
    pub fn call_all<'a, T: Send, R: Send + 'a, F: Future<Output = R> + Send + 'a>(
        &'a mut self,
        calls: impl IntoIterator<Item = (NodeId, T)>,
        action: impl Fn(Node<'a, P>, T) -> F + Sync,
    ) -> Vec<R> {
        let (ids, inputs): (Vec<_>, Vec<_>) =
            calls.into_iter().map(|(id, input)| (id, Mutex::new(Some(input)))).unzip();
        for &id in &ids {
            assert!(self.online[id], "node {id} is offline");
        }
        let results: Arc<Vec<_>> = Arc::new(ids.iter().map(|_| Mutex::new(None)).collect());
        self.new_order();
        let starts = ids.into_iter().enumerate().map(|(i, id)| (id, Start::Call(i))).collect();
        let net = &*self;
        net.attack.run_tasks(net, starts, &|i, node| {
            let input = inputs[i].lock().unwrap().take().expect("each call starts once");
            let (action, results) = (action(node, input), results.clone());
            Box::pin(async move {
                let result = action.await;
                *results[i].lock().unwrap() = Some(result);
            })
        });
        let result = |result: &Mutex<Option<R>>| result.lock().unwrap().take();
        results.iter().map(|r| result(r).expect("every call has finished")).collect()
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
        for node in &self.nodes {
            for (kind, count) in node.traffic.try_borrow().expect("no node runs now").iter() {
                let total = traffic.counts.entry(*kind).or_default();
                total.messages += count.messages;
                total.bytes += count.bytes;
            }
        }
        traffic
    }
    /// What one node sent in this measurement period.
    pub fn traffic_of(&self, id: NodeId) -> Vec<(Kind, Count)> {
        self.nodes[id].traffic.try_borrow().expect("no node runs now").clone()
    }
    /// Runs `step`, `start` or `stop` of some nodes at the same time.
    fn run_nodes(&mut self, ids: impl IntoIterator<Item = NodeId>, what: Run) {
        self.new_order();
        let starts = ids.into_iter().map(|id| (id, Start::Run(what))).collect();
        self.attack.run_tasks(self, starts, &|_, _| unreachable!("there are no calls"));
    }
    /// Gives the nodes a new random order for the messages that arrive at the same time.
    fn new_order(&mut self) {
        self.order_seed = mix(self.order_seed.wrapping_add(1));
    }
    fn note(&mut self, values: [usize; 3]) {
        self.conditions =
            values.iter().fold(self.conditions, |h, &v| mix(h ^ mix(v as u64 + 1)));
    }
}

#[derive(Clone, Copy)]
enum Run {
    Start,
    Step,
    Stop,
}

/// A guard that can't be held across an `.await`, because tasks must be `Send`.
///
/// ```
/// # use peerlab::*;
/// # struct Counter(u64);
/// # impl Protocol for Counter {
/// #     type Message = ();
/// #     type Metrics = ();
/// #     type Public = ();
/// #     fn describe(_: &()) -> (&'static str, u64) { ("ping", 1) }
/// #     async fn receive(_: &Node<'_, Self>, _: NodeId, _: ()) -> Option<()> { None }
/// async fn step(node: &Node<'_, Self>) {
///     node.state().0 += 1;
///     node.request(0, ()).await;
/// }
/// # }
/// ```
///
/// Holding the guard doesn't compile:
/// ```compile_fail
/// # use peerlab::*;
/// # struct Counter(u64);
/// # impl Protocol for Counter {
/// #     type Message = ();
/// #     type Metrics = ();
/// #     type Public = ();
/// #     fn describe(_: &()) -> (&'static str, u64) { ("ping", 1) }
/// #     async fn receive(_: &Node<'_, Self>, _: NodeId, _: ()) -> Option<()> { None }
/// async fn step(node: &Node<'_, Self>) {
///     let mut state = node.state();
///     node.request(0, ()).await;
///     state.0 += 1;
/// }
/// # }
/// ```
struct NotSend<G>(G, PhantomData<*const ()>);
impl<G> NotSend<G> {
    fn new(guard: G) -> Self {
        NotSend(guard, PhantomData)
    }
}
impl<G: Deref> Deref for NotSend<G> {
    type Target = G::Target;
    fn deref(&self) -> &G::Target {
        &self.0
    }
}
impl<G: DerefMut> DerefMut for NotSend<G> {
    fn deref_mut(&mut self) -> &mut G::Target {
        &mut self.0
    }
}

/// One node while it runs: all that a protocol can see and do.
/// It reaches its own state with `state`, and others only with messages.
pub struct Node<'a, P: Protocol> {
    pub id: NodeId,
    net: &'a Network<P>,
    cause: Cause,
    nested: u16,
    task: u32,
}

impl<P: Protocol> Node<'_, P> {
    fn slot(&self) -> &Slot<P> {
        &self.net.nodes[self.id]
    }
    /// The node's own state. It can't be held during a request, because it may change meanwhile.
    pub fn state(&self) -> impl DerefMut<Target = P> + '_ {
        NotSend::new(self.slot().state.try_borrow_mut().unwrap_or_else(|_| panic!("the node already uses its state")))
    }
    pub fn public(&self) -> &P::Public {
        &self.net.public
    }
    /// What this node counts for the measurements.
    pub fn metrics(&self) -> impl DerefMut<Target = P::Metrics> + '_ {
        NotSend::new(self.slot().metrics.try_borrow_mut().unwrap_or_else(|_| panic!("the node already uses its metrics")))
    }
    pub fn rng(&self) -> impl DerefMut<Target = Rng> + '_ {
        NotSend::new(self.slot().rng.try_borrow_mut().unwrap_or_else(|_| panic!("the node already uses its random numbers")))
    }
    pub fn now(&self) -> f64 {
        self.net.now()
    }
    pub fn nodes(&self) -> usize {
        self.net.nodes()
    }
    /// Sends a message and waits for the answer. The node may receive messages meanwhile.
    pub async fn request(&self, to: NodeId, message: P::Message) -> Option<P::Message> {
        let request = self.post(to, message, true)?;
        self.answer_to(request).await
    }
    /// Sends all messages at the same time and waits for all answers. They have the same order.
    pub async fn request_all(
        &self,
        messages: impl IntoIterator<Item = (NodeId, P::Message)>,
    ) -> Vec<Option<P::Message>> {
        let sent = messages.into_iter().map(|(to, message)| self.post(to, message, true)).collect();
        self.answers(sent).await
    }
    /// Sends a message without waiting. The answer of `receive`, if any, is dropped.
    pub fn send(&self, to: NodeId, message: P::Message) {
        self.post(to, message, false);
    }
    fn post(&self, to: NodeId, message: P::Message, wait: bool) -> Option<u32> {
        self.count(&message);
        assert!(self.nested < MAX_NESTED, "more than {MAX_NESTED} nested requests");
        self.net.online[to].then(|| self.ask(to, message, wait))
    }
    fn count(&self, message: &P::Message) {
        let (message, bytes) = P::describe(message);
        let from_attacker = self.net.is_attacker(self.id);
        let kind = Kind { message, cause: self.cause, from_attacker };
        let mut counts = own(&self.slot().traffic);
        let i = counts.iter().position(|(k, _)| *k == kind).unwrap_or_else(|| {
            counts.push((kind, Count::default()));
            counts.len() - 1
        });
        counts[i].1.messages += 1;
        counts[i].1.bytes += bytes;
    }
}

/// A node that attacks. It has what `node` has, and knows more.
pub struct Attacker<'a, P: Protocol, A> {
    pub node: Node<'a, P>,
    all: &'a Attackers<A>,
}

impl<P: Protocol, A: Attack<P>> Attacker<'_, P, A> {
    /// The memory of all attackers, as it was when this round began.
    pub fn shared(&self) -> impl Deref<Target = A> + '_ {
        NotSend::new(self.all.shared.try_borrow().expect("nothing changes the shared memory during a round"))
    }
    /// Changes the shared memory at the end of the round, in the order of the attackers' numbers.
    pub fn change_shared(&self, change: impl FnOnce(&mut A) + Send + 'static) {
        self.all.changes[self.node.group()].lock().unwrap().push(Box::new(change));
    }
    /// Tells which nodes attack.
    pub fn config(&self) -> &Config {
        &self.node.net.config
    }
}

type Change<A> = Box<dyn FnOnce(&mut A) + Send>;

struct Attackers<A> {
    shared: AtomicRefCell<A>,
    /// The changes of this round, for each group of nodes in the engine.
    changes: Vec<Mutex<Vec<Change<A>>>>,
}

/// `Attackers` without its type, so that `Network` doesn't need to name the attack.
trait AnyAttack<P: Protocol>: Send + Sync {
    /// See `engine::run_tasks`.
    fn run_tasks<'a>(
        &'a self,
        net: &'a Network<P>,
        starts: Vec<(NodeId, Start)>,
        call: &(dyn Fn(usize, Node<'a, P>) -> Task<'a> + Sync),
    );
    /// Makes the changes to the shared memory, in an order that doesn't depend on the threads.
    fn end_round(&self);
}
impl<P: Protocol, A: Attack<P>> AnyAttack<P> for Attackers<A> {
    fn run_tasks<'a>(
        &'a self,
        net: &'a Network<P>,
        starts: Vec<(NodeId, Start)>,
        call: &(dyn Fn(usize, Node<'a, P>) -> Task<'a> + Sync),
    ) {
        run_tasks(net, starts, call, |node, job| async move {
            match job {
                Job::Call(action) => action.await,
                Job::Run(run) if net.is_attacker(node.id) => {
                    let attacker = Attacker { node, all: self };
                    match run {
                        Run::Start => A::start(&attacker).await,
                        Run::Step => A::step(&attacker).await,
                        Run::Stop => {}
                    }
                }
                Job::Run(Run::Start) => P::start(&node).await,
                Job::Run(Run::Step) => P::step(&node).await,
                Job::Run(Run::Stop) => P::stop(&node).await,
                Job::Receive(from, message) if net.is_attacker(node.id) => {
                    let attacker = Attacker { node, all: self };
                    let answer = A::receive(&attacker, from.node, message).await;
                    attacker.node.answer(from, answer);
                }
                Job::Receive(from, message) => {
                    let answer = P::receive(&node, from.node, message).await;
                    node.answer(from, answer);
                }
            }
        });
    }
    fn end_round(&self) {
        let mut shared = self.shared.try_borrow_mut().expect("no attacker runs between rounds");
        for changes in &self.changes {
            changes.lock().unwrap().drain(..).for_each(|change| change(&mut shared));
        }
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
    let Ok(measurements) = run_each(experiment, |_, _| Ok::<_, Infallible>(()));
    measurements
}

/// Runs one simulation and calls `save` for every measurement as soon as it is there.
fn run_each<
    P: Protocol,
    O: Outages<P>,
    A: Attack<P>,
    U: Application<P>,
    M: Measure<P, A, U>,
    E,
>(
    experiment: &Experiment<impl Fn(&Config) -> P::Public, impl Fn(&Config, NodeId, &mut Rng) -> P, O, A, U, M>,
    mut save: impl FnMut(&Network<P>, &Measurement<M::Result>) -> Result<(), E>,
) -> Result<Vec<Measurement<M::Result>>, E> {
    let s = &experiment.config;
    let (attack, mut application) = (experiment.attack.clone(), experiment.application.clone());
    let mut measure = experiment.measure.clone();
    let (n, seed) = (s.nodes, s.seed);
    let (period, periods) = s.periods();
    let mut outages = experiment.outages.clone();
    let each = |name| move |i: NodeId| Rng::new(seed, name, &[i as u64]);
    let public_rng = |step| Rng::new(seed, "public", &[step]);
    let mut public = (experiment.public)(s);
    P::update_public(&mut public, 0.0, &mut public_rng(0));
    let engine = Engine::new(n, s.threads);
    let changes = (0..engine.groups()).map(|_| Mutex::default()).collect();
    let attack = Arc::new(Attackers { shared: AtomicRefCell::new(attack), changes });
    let slot = |i| Slot {
        state: AtomicRefCell::new((experiment.protocol)(s, i, &mut each("new node")(i))),
        metrics: AtomicRefCell::default(),
        rng: AtomicRefCell::new(each("node")(i)),
        traffic: AtomicRefCell::default(),
    };
    let mut net = Network {
        config: s.clone(),
        public,
        nodes: (0..n).map(slot).collect(),
        online: vec![true; n],
        first_attacker: s.attacker_nodes().start,
        attack: attack.clone(),
        engine,
        order_seed: Rng::new(seed, "order", &[]).next(),
        steps: 0,
        use_rng: Rng::new(seed, "experiment", &[]),
        online_seconds: 0.0,
        conditions: 0,
    };
    net.note([0, s.attacker_nodes().len(), 0]);
    net.run_nodes(s.attacker_nodes(), Run::Start);
    net.run_nodes(s.honest_nodes(), Run::Start);
    let mut measurements = vec![];
    for step in 0..period * periods {
        net.steps = step;
        if step > 0 {
            let now = net.now();
            P::update_public(&mut net.public, now, &mut public_rng(step));
        }
        let (mut leave, mut back) = (vec![], vec![]);
        let mut online = net.online.clone();
        for switch in outages.step(&net, &mut Rng::new(seed, "outages", &[step])) {
            let (id, on) = match switch {
                Switch::Off(id) => (id, false),
                Switch::On(id) => (id, true),
            };
            // Attackers stay online. One that wants to look offline stays silent.
            if net.is_attacker(id) || online[id] == on {
                continue;
            }
            assert!(online[id] == net.online[id], "node {id} switches twice in one step");
            net.note([1, id, on as usize]);
            online[id] = on;
            if on { back.push(id) } else { leave.push(id) }
        }
        net.run_nodes(leave, Run::Stop);
        net.online = online;
        net.run_nodes(back, Run::Start);
        let ids: Vec<_> = (0..n).filter(|&id| net.online[id]).collect();
        net.online_seconds += net.honest_online().len() as f64 * s.step;
        net.run_nodes(ids, Run::Step);
        application.use_network(&mut net);
        if (step + 1) % period == 0 {
            let mut metrics: Vec<_> =
                net.nodes.iter_mut().map(|n| std::mem::take(n.metrics.get_mut())).collect();
            let shared = attack.shared.borrow();
            let result = measure.measure(&net, &mut metrics, &shared, &application);
            let measurement = Measurement { end: (step + 1) as f64 * s.step, conditions: net.conditions, result };
            save(&net, &measurement)?;
            measurements.push(measurement);
            for (node, metrics) in net.nodes.iter_mut().zip(metrics) {
                *node.metrics.get_mut() = metrics;
                node.traffic.get_mut().clear();
            }
            net.conditions = 0;
            net.online_seconds = 0.0;
        }
    }
    Ok(measurements)
}

/// Runs `run` for every item, as many at a time as rayon has threads (one per CPU core), and returns the results in order.
pub fn parallel<T: Sync, R: Send>(items: &[T], run: impl Fn(&T) -> R + Sync + Send) -> Vec<R> {
    items.par_iter().map(run).collect()
}
