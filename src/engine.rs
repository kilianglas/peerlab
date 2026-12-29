//! Runs tasks of many nodes in rounds. The result doesn't depend on the number of threads.
//!
//! In a round, every node with events starts or resumes its tasks. What they send arrives in the
//! next round, ordered by sender. So nodes of one round never see each other, and any thread can
//! take any node.
use crate::{mix, Cause, Network, Node, NodeId, Protocol, Run};
use rayon::prelude::*;
use rayon::{current_thread_index, ThreadPool, ThreadPoolBuilder};
use std::collections::BTreeMap;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::{Mutex, OnceLock, RwLock, RwLockWriteGuard};
use std::task::{Context, Poll, Waker};

/// Nodes are split into this many groups. Threads take one group at a time.
const GROUPS: usize = 256;
/// Rounds with fewer events run on one thread, because waking the others takes longer.
const FEW_EVENTS: usize = 512;

pub(crate) type Task<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// Where an answer goes.
#[derive(Clone, Copy)]
pub(crate) struct Sender {
    pub node: NodeId,
    task: usize,
    /// `None` if the sender doesn't wait.
    request: Option<u64>,
}

/// What a new task does.
pub(crate) enum Job<'a, M> {
    Run(Run),
    Call(Task<'a>),
    Receive(Sender, M),
}

/// What a task without a message does. `Call` has the number of the call.
#[derive(Clone, Copy)]
pub(crate) enum Start {
    Run(Run),
    Call(usize),
}

pub(crate) struct Event<M> {
    to: NodeId,
    order: (u64, u64),
    what: What<M>,
}

enum What<M> {
    Start(Start),
    Request { from: Sender, message: M, cause: Cause, nested: usize },
    Answer { task: usize, request: u64, message: Option<M> },
}

/// How the tasks of a group reach the engine while they run.
/// Aligned, so that two threads never write to the same cache line.
#[repr(align(128))]
pub(crate) struct Port<M> {
    sent: Vec<Event<M>>,
    answer: Option<(u64, Option<M>)>,
    counter: u64,
    round: u64,
}

/// What one thread sent, for each group.
type Outbox<M> = Vec<RwLock<Vec<Event<M>>>>;

/// The parts of the engine that stay for the whole run. All locks are always free: a thread only
/// uses what belongs to itself or to the group that it runs.
pub(crate) struct Engine<M> {
    ports: Vec<RwLock<Port<M>>>,
    /// The events of this round and of the next one, for each thread that sent them.
    outboxes: [Vec<Outbox<M>>; 2],
    threads: usize,
    /// Starts with the first round that needs it.
    pool: OnceLock<ThreadPool>,
}
impl<M> Engine<M> {
    pub fn new(nodes: usize, threads: usize) -> Self {
        let groups = nodes.div_ceil(group_size(nodes));
        let threads = threads.min(groups).max(1);
        let outboxes = || {
            (0..threads).map(|_| (0..groups).map(|_| RwLock::default()).collect()).collect()
        };
        let port = || RwLock::new(Port { sent: vec![], answer: None, counter: 0, round: 0 });
        Engine {
            ports: (0..groups).map(|_| port()).collect(),
            outboxes: [outboxes(), outboxes()],
            threads,
            pool: OnceLock::new(),
        }
    }
    /// The threads for a round with this many events, or `None` to run it on the current thread.
    fn pool(&self, events: usize) -> Option<&ThreadPool> {
        let start = || {
            let pool = ThreadPoolBuilder::new().num_threads(self.threads).build();
            pool.expect("the threads can't start")
        };
        (self.threads > 1 && events >= FEW_EVENTS).then(|| self.pool.get_or_init(start))
    }
    pub fn groups(&self) -> usize {
        self.ports.len()
    }
}
/// Locks something that no other thread uses now.
pub(crate) fn own<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.try_write().expect("only one thread at a time uses this")
}
fn group_size(nodes: usize) -> usize {
    nodes.div_ceil(GROUPS).max(1)
}

impl<P: Protocol> Node<'_, P> {
    pub(crate) fn group(&self) -> usize {
        self.id / group_size(self.net.nodes())
    }
    fn port(&self) -> RwLockWriteGuard<'_, Port<P::Message>> {
        own(&self.net.engine.ports[self.group()])
    }
    /// A place in the order of what arrives at `to`. The order of the senders is random, and another
    /// one for every receiver and round, so no node is favored.
    fn next_order(&self, to: NodeId) -> (u64, u64) {
        let mut port = self.port();
        port.counter += 1;
        let receiver = mix(mix(self.net.order_seed ^ port.round) ^ to as u64);
        (mix(receiver ^ self.id as u64), port.counter)
    }
    /// Returns the number of the request.
    pub(crate) fn deliver(&self, to: NodeId, message: P::Message, wait: bool) -> u64 {
        let order = self.next_order(to);
        let from = Sender { node: self.id, task: self.task, request: wait.then_some(order.1) };
        let what = What::Request { from, message, cause: self.cause, nested: self.nested + 1 };
        self.port().sent.push(Event { to, order, what });
        order.1
    }
    /// Waits for the answer to one request.
    pub(crate) async fn answer_to(&self, request: u64) -> Option<P::Message> {
        poll_fn(|_| match self.port().answer.take_if(|(number, _)| *number == request) {
            Some((_, answer)) => Poll::Ready(answer),
            None => Poll::Pending,
        })
        .await
    }
    /// Waits for the answers to these requests. The answer to `None` is `None`.
    pub(crate) async fn answers(&self, sent: Vec<Option<u64>>) -> Vec<Option<P::Message>> {
        let mut answers: Vec<_> = sent.iter().map(|_| None).collect();
        let numbers = sent.iter().enumerate();
        let mut waiting: BTreeMap<_, _> = numbers.filter_map(|(i, sent)| Some(((*sent)?, i))).collect();
        poll_fn(|_| {
            if let Some((request, answer)) = self.port().answer.take_if(|a| waiting.contains_key(&a.0)) {
                answers[waiting.remove(&request).expect("checked above")] = answer;
            }
            if waiting.is_empty() { Poll::Ready(()) } else { Poll::Pending }
        })
        .await;
        answers
    }
    pub(crate) fn answer(&self, to: Sender, message: Option<P::Message>) {
        let Some(request) = to.request else { return };
        if let Some(message) = &message {
            self.count(message);
        }
        let order = self.next_order(to.node);
        let what = What::Answer { task: to.task, request, message };
        self.port().sent.push(Event { to: to.node, order, what });
    }
}

/// The unfinished tasks of a group.
/// The memory of a finished task is used again, because allocations slow down many threads.
#[repr(align(128))]
struct Tasks<F> {
    tasks: Vec<Pin<Box<Option<F>>>>,
    free: Vec<usize>,
}

struct Phase<'a, 'b, P: Protocol, F, S> {
    net: &'a Network<P>,
    call: &'b (dyn Fn(usize, Node<'a, P>) -> Task<'a> + Sync),
    task: S,
    groups: Vec<Mutex<Tasks<F>>>,
}

/// Runs a task for each entry of `starts`, and all that they cause, until all have finished.
/// `call` creates the action of a call, and `task` turns any job into a task.
pub(crate) fn run_tasks<'a, P, F, S>(
    net: &'a Network<P>,
    starts: Vec<(NodeId, Start)>,
    call: &(dyn Fn(usize, Node<'a, P>) -> Task<'a> + Sync),
    task: S,
) where
    P: Protocol,
    F: Future<Output = ()> + Send,
    S: Fn(Node<'a, P>, Job<'a, P::Message>) -> F + Sync,
{
    let empty = |_| Mutex::new(Tasks { tasks: vec![], free: vec![] });
    let phase = Phase {
        net,
        call,
        task,
        groups: (0..net.engine.groups()).map(empty).collect(),
    };
    let mut events = starts.len();
    let size = group_size(net.nodes());
    for (i, (to, start)) in starts.into_iter().enumerate() {
        let event = Event { to, order: (0, i as u64), what: What::Start(start) };
        own(&net.engine.outboxes[0][0][to / size]).push(event);
    }
    let mut round = 0;
    while events > 0 {
        events = match net.engine.pool(events) {
            Some(pool) => pool.install(|| {
                let groups = (0..net.engine.groups()).into_par_iter();
                let thread = || current_thread_index().expect("the pool runs this");
                groups.map_init(Vec::new, |buffer, group| phase.run_group(group, round, buffer, thread())).sum()
            }),
            None => {
                let mut buffer = vec![];
                (0..net.engine.groups()).map(|group| phase.run_group(group, round, &mut buffer, 0)).sum()
            }
        };
        net.attack.end_round();
        round += 1;
    }
    let unfinished = |group: &Mutex<Tasks<F>>| group.lock().unwrap().tasks.iter().any(|task| task.is_some());
    assert!(!phase.groups.iter().any(unfinished), "a node waits for something that is no request");
}

impl<'a, P, F, S> Phase<'a, '_, P, F, S>
where
    P: Protocol,
    F: Future<Output = ()> + Send,
    S: Fn(Node<'a, P>, Job<'a, P::Message>) -> F + Sync,
{
    /// Handles the events of a group and returns how many it sent. `events` is an empty buffer.
    fn run_group(
        &self,
        group: usize,
        round: usize,
        events: &mut Vec<Event<P::Message>>,
        thread: usize,
    ) -> usize {
        let [now, next] = [round % 2, (round + 1) % 2].map(|i| &self.net.engine.outboxes[i]);
        for outbox in now {
            events.append(&mut own(&outbox[group]));
        }
        if events.is_empty() {
            return 0;
        }
        events.sort_unstable_by_key(|event| (event.to, event.order));
        let mut tasks = self.groups[group].lock().unwrap();
        let port = &self.net.engine.ports[group];
        own(port).round = round as u64;
        for Event { to, what, .. } in events.drain(..) {
            let node = |cause, nested, task| Node { id: to, net: self.net, cause, nested, task };
            let i = match what {
                What::Start(Start::Run(run)) => {
                    let attacker = self.net.is_attacker(to);
                    let cause = if attacker { Cause::Attack } else { Cause::Upkeep };
                    tasks.add(|i| (self.task)(node(cause, 0, i), Job::Run(run)))
                }
                What::Start(Start::Call(call)) => tasks.add(|i| {
                    let action = (self.call)(call, node(Cause::Application, 0, i));
                    (self.task)(node(Cause::Application, 0, i), Job::Call(action))
                }),
                What::Request { from, message, cause, nested } => {
                    tasks.add(|i| (self.task)(node(cause, nested, i), Job::Receive(from, message)))
                }
                What::Answer { task, request, message } => {
                    own(port).answer = Some((request, message));
                    task
                }
            };
            // A task can finish without waiting for all answers. A late answer then finds no task or
            // a new one, which ignores it, because the request has another number.
            let slot = &mut tasks.tasks[i];
            let context = &mut Context::from_waker(Waker::noop());
            if slot.as_mut().as_pin_mut().is_some_and(|task| task.poll(context).is_ready()) {
                slot.set(None);
                tasks.free.push(i);
            }
            own(port).answer = None;
        }
        let size = group_size(self.net.nodes());
        let mut port = own(port);
        let sent = port.sent.len();
        for event in port.sent.drain(..) {
            own(&next[thread][event.to / size]).push(event);
        }
        sent
    }
}

impl<F> Tasks<F> {
    fn add(&mut self, task: impl FnOnce(usize) -> F) -> usize {
        let i = self.free.pop().unwrap_or_else(|| {
            self.tasks.push(Box::pin(None));
            self.tasks.len() - 1
        });
        self.tasks[i].set(Some(task(i)));
        i
    }
}
