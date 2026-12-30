//! Runs tasks of many nodes in rounds. The result doesn't depend on the number of threads.
//!
//! In a round, every node with events starts or resumes its tasks. What they send arrives in the
//! next round, ordered by sender. So nodes of one round never see each other, and any thread can
//! take any node.
use crate::{mix, Cause, Network, Node, NodeId, Protocol, Run};
use atomic_refcell::{AtomicRefCell, AtomicRefMut};
use rayon::prelude::*;
use rayon::{current_thread_index, ThreadPool, ThreadPoolBuilder};
use std::collections::BTreeMap;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::{Mutex, OnceLock};
use std::task::{Context, Poll, Waker};

/// Nodes are split into this many groups. Threads take one group at a time.
const GROUPS: usize = 256;
/// Rounds with fewer events run on one thread, because waking the others takes longer.
const FEW_EVENTS: usize = 512;
/// Tasks share memory blocks of this many places, because single allocations slow down many threads.
const BLOCK: usize = 32;

pub(crate) type Task<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// Where an answer goes.
#[derive(Clone, Copy)]
pub(crate) struct Sender {
    pub node: NodeId,
    task: u32,
    /// `None` if the sender doesn't wait.
    request: Option<u32>,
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

/// Small, because events are sorted and moved often. What a field means depends on `what`.
pub(crate) struct Event<M> {
    order: u64,
    to: u32,
    from: u32,
    /// Orders what one sender sends to one receiver. It is also the number of a request.
    counter: u32,
    /// The task that waits for the answer, on the sender's side for `Request`.
    task: u32,
    nested: u16,
    cause: Cause,
    what: What<M>,
}

enum What<M> {
    Start(Start),
    Request { wait: bool, message: M },
    Answer { request: u32, message: Option<M> },
}

/// How the tasks of a group reach the engine while they run.
/// Aligned, so that two threads never write to the same cache line.
#[repr(align(128))]
pub(crate) struct Port<M> {
    sent: Vec<Event<M>>,
    answer: Option<(u32, Option<M>)>,
    counter: u32,
    round: u64,
}

/// What one thread sent, for each group.
type Outbox<M> = Vec<AtomicRefCell<Vec<Event<M>>>>;

/// The parts of the engine that stay for the whole run. All locks are always free: a thread only
/// uses what belongs to itself or to the group that it runs.
pub(crate) struct Engine<M> {
    ports: Vec<AtomicRefCell<Port<M>>>,
    /// The events of this round and of the next one, for each thread that sent them.
    outboxes: [Vec<Outbox<M>>; 2],
    group_size: usize,
    threads: usize,
    /// Starts with the first round that needs it.
    pool: OnceLock<ThreadPool>,
}
impl<M> Engine<M> {
    pub fn new(nodes: usize, threads: usize) -> Self {
        let groups = nodes.div_ceil(group_size(nodes));
        let threads = threads.min(groups).max(1);
        let outboxes = || {
            (0..threads).map(|_| (0..groups).map(|_| AtomicRefCell::default()).collect()).collect()
        };
        let port = || AtomicRefCell::new(Port { sent: vec![], answer: None, counter: 0, round: 0 });
        Engine {
            ports: (0..groups).map(|_| port()).collect(),
            outboxes: [outboxes(), outboxes()],
            group_size: group_size(nodes),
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
pub(crate) fn own<T>(lock: &AtomicRefCell<T>) -> AtomicRefMut<'_, T> {
    lock.borrow_mut()
}
fn group_size(nodes: usize) -> usize {
    nodes.div_ceil(GROUPS).max(1)
}

impl<P: Protocol> Node<'_, P> {
    pub(crate) fn group(&self) -> usize {
        self.id / self.net.engine.group_size
    }
    fn port(&self) -> AtomicRefMut<'_, Port<P::Message>> {
        own(&self.net.engine.ports[self.group()])
    }
    /// Sends something and returns its number. The order of the senders is random, and another one
    /// for every receiver and round, so no node is favored.
    fn deliver(&self, to: NodeId, task: u32, what: What<P::Message>) -> u32 {
        let mut port = self.port();
        port.counter = port.counter.checked_add(1).expect("too many messages at once");
        let receiver = mix(mix(self.net.order_seed ^ port.round) ^ to as u64);
        let event = Event {
            order: mix(receiver ^ self.id as u64),
            to: to as u32,
            from: self.id as u32,
            counter: port.counter,
            task,
            nested: self.nested + 1,
            cause: self.cause,
            what,
        };
        port.sent.push(event);
        port.counter
    }
    pub(crate) fn ask(&self, to: NodeId, message: P::Message, wait: bool) -> u32 {
        self.deliver(to, self.task, What::Request { wait, message })
    }
    /// Waits for the answer to one request.
    pub(crate) async fn answer_to(&self, request: u32) -> Option<P::Message> {
        poll_fn(|_| match self.port().answer.take_if(|(number, _)| *number == request) {
            Some((_, answer)) => Poll::Ready(answer),
            None => Poll::Pending,
        })
        .await
    }
    /// Waits for the answers to these requests. The answer to `None` is `None`.
    pub(crate) async fn answers(&self, sent: Vec<Option<u32>>) -> Vec<Option<P::Message>> {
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
        self.deliver(to.node, to.task, What::Answer { request, message });
    }
}

/// The unfinished tasks of a group.
/// The place of a finished task is used again.
#[repr(align(128))]
struct Tasks<F> {
    /// Blocks of `BLOCK` places. They never move, because tasks must stay where they are.
    blocks: Vec<Box<[Option<F>]>>,
    free: Vec<u32>,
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
    let empty = |_| Mutex::new(Tasks { blocks: vec![], free: vec![] });
    let phase = Phase {
        net,
        call,
        task,
        groups: (0..net.engine.groups()).map(empty).collect(),
    };
    for port in &net.engine.ports {
        own(port).counter = 0;
    }
    let mut events = starts.len();
    assert!(events < u32::MAX as usize, "too many calls at once");
    let size = net.engine.group_size;
    for (i, (to, start)) in starts.into_iter().enumerate() {
        let event = Event {
            order: 0,
            to: to as u32,
            from: 0,
            counter: i as u32,
            task: 0,
            nested: 0,
            cause: Cause::Upkeep,
            what: What::Start(start),
        };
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
    let unfinished = |group: &Mutex<Tasks<F>>| group.lock().unwrap().unfinished();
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
        events.sort_unstable_by_key(|event| (event.to, event.order, event.counter));
        let mut tasks = self.groups[group].lock().unwrap();
        let port = &self.net.engine.ports[group];
        own(port).round = round as u64;
        for Event { to, from, counter, task, nested, cause, what, .. } in events.drain(..) {
            let to = to as NodeId;
            let node = |cause, nested, task| Node { id: to, net: self.net, cause, nested, task };
            let is_answer = matches!(what, What::Answer { .. });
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
                What::Request { wait, message } => {
                    let from = Sender { node: from as NodeId, task, request: wait.then_some(counter) };
                    tasks.add(|i| (self.task)(node(cause, nested, i), Job::Receive(from, message)))
                }
                What::Answer { request, message } => {
                    own(port).answer = Some((request, message));
                    task
                }
            };
            // A task can finish without waiting for all answers. A late answer then finds no task or
            // a new one, which ignores it, because the request has another number.
            let mut slot = tasks.place(i);
            let context = &mut Context::from_waker(Waker::noop());
            if slot.as_mut().as_pin_mut().is_some_and(|task| task.poll(context).is_ready()) {
                slot.set(None);
                tasks.free.push(i);
            }
            if is_answer {
                own(port).answer = None;
            }
        }
        let size = self.net.engine.group_size;
        let mut port = own(port);
        let sent = port.sent.len();
        for event in port.sent.drain(..) {
            own(&next[thread][event.to as usize / size]).push(event);
        }
        sent
    }
}

impl<F> Tasks<F> {
    fn unfinished(&self) -> bool {
        self.free.len() < self.blocks.len() * BLOCK
    }
    fn place(&mut self, i: u32) -> Pin<&mut Option<F>> {
        let place = &mut self.blocks[i as usize / BLOCK][i as usize % BLOCK];
        // SAFETY: a block is never moved or resized, and only this function gives access to a task.
        unsafe { Pin::new_unchecked(place) }
    }
    fn add(&mut self, task: impl FnOnce(u32) -> F) -> u32 {
        if self.free.is_empty() {
            let start = self.blocks.len() * BLOCK;
            let end = u32::try_from(start + BLOCK).expect("too many tasks at once");
            self.blocks.push((0..BLOCK).map(|_| None).collect());
            self.free.extend((start as u32..end).rev());
        }
        let i = self.free.pop().expect("a new block has free places");
        self.place(i).set(Some(task(i)));
        i
    }
}
