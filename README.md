# Peerlab

Peerlab simulates peer-to-peer protocols under outages and attacks. A protocol is the code of one node, written in Rust. Peerlab runs thousands of these nodes, delivers their messages, switches nodes off and on, and counts the traffic.

**It works for any kind of network.** Peerlab knows nothing about lookups, routing tables or broadcasts. The protocol defines those, and the measurements define what counts as success.

**Status:** early prototype, about 540 lines of Rust without dependencies. It is not on crates.io yet, and no real protocol has been tried on it.

Run the [gossip example](examples/gossip.rs):

```sh
cargo run --release --example gossip
```

## Overview

![Every step changes the network, then runs all nodes in it. Honest nodes run the protocol, attackers run the attack.](docs/step.svg)

An experiment has six parts:

- **Outages:** a rule that decides which honest nodes go offline or come back, and when. Offline nodes do not respond to messages and may run shutdown logic before going offline and re-initialization logic when coming back online.
- **Protocol logic:** the state and code of one node. It defines a step function that runs periodic protocol logic and defines how requests are answered, including application-level ones. It can also define hooks that run when a node comes online, at the beginning or after an outage, and before it goes offline, metrics that each node tracks, and read-only public data that all nodes share, e.g., a random beacon.
- **Attack logic:** the shared memory and code of all attacker nodes. Defines step function and message-processing logic like honest protocol nodes, but has access to shared state. A fixed share of the nodes are attackers for the whole run; honest nodes are never taken over.
- **Application-level calls (optional):** allows to implement any application-level logic for experiments, e.g., publishing messages on a gossip network or performing lookups in a DHT.
- **Measurements:** honest and attacker nodes can track metrics during their step functions or when receiving messages. At the end of each measurement period, the measurement logic reads these metrics, the traffic and the state of all nodes. Only the result that it returns is kept.
- **Config:** the general values, such as network size, share of attackers, step length, measurement period, duration, seed and any protocol- or experiment-specific configuration values.

The sections below describe the traits. The [gossip example](#example-gossip) at the end uses all six parts and shows the config.

## `Node` and `Network`

The functions of the traits reach the network through one of these types:

- `Node`: what **one** node can see and do. The functions of a protocol get it as `node`. Its calls are listed below.
- `Attacker`: a `Node` with access to the shared memory of the attackers and the config. The functions of an attack get it as `attacker`.
- `Network`: the **whole** network. Applications, measurements and outage rules get it as `net`.

The functions of a protocol get `node` instead of `self`. Its calls are all that a node can see and do:

- `node.id`: the number of this node, which other nodes use as its address. A protocol should use it only for that. If it broke ties by the lowest number, for example, honest nodes would always win, because they have the lowest numbers.
- `node.state()`: the node’s own state, to read and change. A node can’t hold a reference into it during a request, because the state may change.
- `node.request(to, msg)`: sends a message to another node and returns the answer. It calls `receive` of the other node at once, so the answer arrives in the same step. Note, that a node can send its own requests as part of its `receive` logic before it answers.
- `node.rng()`: the node’s own random numbers. They depend only on the seed and the node, so a run can be repeated.
- `node.now()`: the time since the start of the run, in seconds. It stays the same during a step.
- `node.nodes()`: the number of nodes in the network, including attackers and offline nodes.
- `node.metrics()`: the node’s own metrics, to read and change. The measurement reads them at the end of each period.
- `node.public()`: the public data, which all nodes know, such as a random beacon or a member list. Nodes can only read it. Otherwise they could exchange information without messages, and the traffic would look too low.

All three users of `Network` can read these. An `id` is the number of a node, of type `NodeId`:

- `net.state(id)`: the state of any node.
- `net.honest_online()`: all honest online nodes.
- `net.is_online(id)`, `net.is_attacker(id)`: the status of a node.
- `net.now()`, `net.nodes()`, `net.public()`, `net.config()`: the time in seconds, the number of nodes, the public data and the config. The first three return the same as on `node`.
- `net.traffic()`, `net.traffic_of(id)`: the messages and bytes sent in this measurement period.

Only applications can also act:

- `net.node(id)`: the `Node` of an online node, to act as its user. The application can call the functions of the protocol with it.
- `net.pick()`: a random honest online node.
- `net.events(per_second)`: how many random events happen in this step, for example how many messages users publish.

## `Protocol` trait

The type that implements `Protocol` holds the state of **one** node. Only `start`, `stop` and `update_public` are optional:

```rust
trait Protocol: Sized {
    type Message;                                                // requests and answers
    type Metrics: Default;                                       // what each node counts, () for nothing
    type Public;                                                 // what all nodes know, () for nothing
    fn describe(msg: &Self::Message) -> (&'static str, u64);     // type and bytes, for the traffic
    fn start(node: &mut Node<Self>) {}                           // at the beginning and after each outage
    fn step(node: &mut Node<Self>);                              // every step while online
    fn receive(node: &mut Node<Self>, from: NodeId, msg: Self::Message)
        -> Option<Self::Message>;                                // the answer, if there is one
    fn stop(node: &mut Node<Self>) {}                            // right before going offline
    fn update_public(public: &mut Self::Public, now: f64, rng: &mut Rng) {}    // every step, before the nodes
}
```

The `protocol` function of the experiment creates the state of each node, and its `public` function creates the public data. Both get the config. After that, Peerlab calls the functions of the trait:

- `describe`: returns the type and size of a message. Peerlab uses them to count the traffic.
- `start`: runs whenever the node comes online, which is once before the first step and again after each outage. Allows for defining custom startup logic, e.g., finding peers.
- `step`: runs in every step while the node is online. This contains any periodic logic of the protocol, e.g., maintenance in a DHT, or forwarding messages in gossip protocol.
- `receive`: handles a message from another node and returns the answer, or `None` for no answer. Offline nodes always return `None`.
- `stop`: runs right before the node goes offline. Allows to define custom shutdown logic.
- `update_public`: changes the public data, for example to set a new beacon value. It runs once before the first `start`, and then at the beginning of each later step. It doesn’t see the state of the nodes.

## `Attack` trait

The type that implements `Attack` holds the memory that **all** attackers share. An attack is written for one protocol, and its functions run on the attackers in place of the protocol’s. All of them are optional:

```rust
trait Attack<P: Protocol>: Clone + 'static {
    fn start(attacker: &mut Attacker<P, Self>) {}        // once for each attacker, before the first step
    fn step(attacker: &mut Attacker<P, Self>) {}         // every step, for each attacker
    fn receive(attacker: &mut Attacker<P, Self>, from: NodeId, msg: P::Message)
        -> Option<P::Message> { None }
}
```

The functions get `attacker` instead of `node`. It gives an attacker everything that a normal node has, and more:

- `attacker.node`: the `Node` of the attacker, with all calls listed above, such as `attacker.node.request(to, msg)`. Each attacker also has the state of a normal node, `attacker.node.state()`.
- `attacker.shared()`: the shared memory, to read and change.
- `attacker.config()`: the config, for example to list all attackers with `attacker_nodes()`.

The `attack` value of the experiment is the shared memory at the beginning of a run. After that, Peerlab calls the functions of the trait:

- `start`: runs once for each attacker, before the first step.
- `step`: runs in every step for each attacker. This contains what attackers do on their own, e.g., flooding other nodes with messages.
- `receive`: handles a message from another node and returns the answer. Without it, attackers never answer. To act honestly in some cases, it can call the protocol: `Gossip::receive(&mut attacker.node, from, msg)`.

There is no `stop`, because attackers are always online and outages don’t affect them. An attacker that wants to look offline stays silent. `Silent` is an included attack that does nothing and works for every protocol.

The set of attackers is fixed. `attackers` in the config sets their share, and the nodes with the highest numbers are the attackers. They can still leave and rejoin or change their identity, if the protocol has such messages.

## `Application` trait

The type that implements `Application` stands for **all** users of the network. It makes the calls that they would make, such as publishing a message or looking up a key. Its fields are its memory, for example what it published and when. It has one function:

```rust
trait Application<P: Protocol>: Clone {
    fn use_network(&mut self, net: &mut Network<P>);         // once per step, after all nodes
}
```

The function gets the whole network as `net`, with all calls of `Network`. It usually picks a node with `net.pick()` and acts as its user with `net.node(id)`.

The `application` value of the experiment is its memory at the beginning of a run. After that, Peerlab calls the function of the trait:

- `use_network`: runs once per step, after the `step` functions of all nodes. This contains all calls of the users, e.g., publishing items at random nodes.

`Never` is an included application that makes no calls and works for every protocol.

## `Measure` trait

The type that implements `Measure` turns what happened in **one** measurement period into one result. Its fields last for the whole run, for example for running totals. It has one function:

```rust
trait Measure<P: Protocol, A, U>: Clone {
    type Result;
    fn measure(
        &mut self,
        net: &Network<P>,                    // the state of all nodes and the traffic, read-only
        metrics: &mut [P::Metrics],          // one entry per node, to read and reset
        attack: &A,                          // the shared memory of the attackers
        application: &U,                     // for example to find out what was published
    ) -> Self::Result;
}
```

The function gets everything that it can measure:

- `net`: the whole network, read-only. This includes the traffic, see below.
- `metrics`: what each node counted, with one entry per node. The counts continue until `measure` resets them, for example with `std::mem::take`.
- `attack`: the shared memory of the attackers.
- `application`: the memory of the application, for example to find out what was published.

The `measure` value of the experiment is the type’s state at the beginning of a run. After that, Peerlab calls the function of the trait:

- `measure`: runs at the end of each measurement period and returns its result. Only the result is kept, so the amount of data doesn’t grow with the number of events. What `measure` leaves out needs a new run.

Questions about the whole network need no metrics. `measure` can read them from the state, for example the share of attackers in the routing tables. `OnlyTraffic` is an included type that measures only the traffic and works for every protocol.

### Traffic

Peerlab counts all messages and their bytes, and starts again after each measurement period:

- `net.traffic()`: the totals of the whole network.
- `net.traffic().bytes_per_second(cause)`, `net.traffic().bytes_per_second_of(type)`: what an honest node sends per second online, on average.
- `net.traffic_of(id)`: what one node sent.

The counts are split by message type, by cause, and by whether the sender is an attacker.

**The cause** is upkeep, application or attack. It depends on who started: the `step` of a node, the application or an attacker. Nested requests and answers get the same cause. A message that is stored and forwarded later counts as upkeep, or as attack if an attacker forwards it.

## `Outages` trait

The type that implements `Outages` is a rule for **all** honest nodes. It decides which of them go offline or come back, and when. Its fields are its settings and its memory. It has one function:

```rust
trait Outages<P: Protocol>: Clone {
    fn step(&mut self, net: &Network<P>, rng: &mut Rng) -> Vec<Switch>;  // Switch::Off(id) or Switch::On(id)
}
```

The function gets what it needs to decide:

- `net`: the whole network, read-only. A rule can take the best-known node offline, for example, like an attacker that floods it with traffic. It then only fits that protocol.
- `rng`: random numbers for outages. They depend only on the seed and the step, so a run can be repeated.

The `outages` value of the experiment is the rule at the beginning of a run. After that, Peerlab calls the function of the trait:

- `step`: runs at the beginning of each step, before the nodes. It returns the nodes that go offline, as `Switch::Off(id)`, and those that come back, as `Switch::On(id)`. Peerlab then calls their `stop` or `start`. Attackers and nodes that already have that status are skipped. Rules should use the time and not count steps, so that they work with any step length.

Two rules are included, and both work for every protocol:

- `RandomOutages::new(0.2, 300.0)`: independent outages. On average, 20% of the honest nodes are offline, and an outage lasts 300 seconds.
- `Never`: no outages.

### Example: a blackout

With this rule, half of the honest nodes fail for a while:

```rust
#[derive(Clone)]
struct Blackout { from: f64, until: f64 }

impl<P: Protocol> Outages<P> for Blackout {
    fn step(&mut self, net: &Network<P>, _rng: &mut Rng) -> Vec<Switch> {
        let dark = net.now() >= self.from && net.now() < self.until;
        let half = 0..net.config().honest_nodes().len() / 2;
        half.map(|id| if dark { Switch::Off(id) } else { Switch::On(id) }).collect()
    }
}
```

## Run it and read the results

An `Experiment` puts the six parts together and describes a run completely:

```rust
let experiment = Experiment {
    config,         // the general values
    public,         // a function that creates the public data
    protocol,       // a function that creates the state of one node
    outages,        // the outage rule
    attack,         // the shared memory of the attackers at the beginning
    application,    // the calls of the users
    measure,        // what to measure
};
let measurements = run(&experiment);
```

A run returns one `Measurement` per measurement period. It has three fields:

| Field | What it holds |
| --- | --- |
| `m.result` | what `measure` returned |
| `m.end` | the end of the measurement period, in seconds |
| `m.conditions` | a number to check that two runs had the same conditions, see below |

### Compare protocols

`parallel` runs several seeds at the same time:

```rust
let seeds: Vec<u64> = (1..=8).collect();
let runs = parallel(&seeds, |&seed| {
    let mut experiment = experiment.clone();
    experiment.config.seed = seed;
    run(&experiment)
});
```

Run both protocols with the same general config, outage rule, seeds and application settings. `m.conditions` is a number computed from the attackers, outages, events and picks. If it differs, the two runs didn’t have the same conditions. This happens when an outage rule reacts to the network. The comparison is then about the same rule, not the same events, and needs more seeds.

## Limits

- **No nodes that join or leave for good.** The number of nodes is fixed, and nodes only have outages.
- **No finished comparison.** Averages and differences over several seeds have to be computed by hand.
- **No delays, timeouts or lost messages.** Results on traffic, attacks, tables and numbers of hops are fine. Lookup times and the speed of parallel requests need the timed mode below.

## Planned: timed mode

In a second mode, time jumps from event to event instead of moving in fixed steps. Answers arrive after a delay or not at all, a rule sets the delay and loss of each message, and nodes use timers. Open questions:

- **Can one protocol run in both modes?** A node would have to pause while it waits for an answer. Rust’s `async` could allow this, if it stays readable and fast enough. This should be tried first.
- **When do rules, applications and measurements run?** Without steps, they have to say when they want to be called next.
- **Do messages share bandwidth?** For file sharing and streaming, several messages at the same time should slow each other down.

## Example: gossip

When a node gets an item for the first time, it passes it on to 5 other nodes in the next step. The setup:

- **Time:** a step is 1 second.
- **Network:** 100 nodes, 30 of them attackers. Each node knows all other nodes.
- **Beacon:** a public random value that changes every minute.
- **Fanout:** 5. The beacon decides which 5 nodes an honest node sends to, and they are different in every step.
- **Attackers:** drop all items they get.
- **Outages:** on average, 20% of the honest nodes are offline. An outage lasts 5 minutes on average.

### Protocol

The messages are the items themselves. Each node counts how many it received and how many of them it already had.

```rust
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
```

### Attack

These attackers never pass items on. Their shared memory counts how many items they dropped.

```rust
#[derive(Clone)]
struct DropItems { dropped: u64 }                        // shared by all attackers

impl Attack<Gossip> for DropItems {
    fn receive(attacker: &mut Attacker<Gossip, Self>, _from: NodeId, _item: Item) -> Option<Item> {
        attacker.shared().dropped += 1;                  // count it, but don't pass it on
        None
    }
}
```

### Application

This application publishes items at random nodes and remembers when.

```rust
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
```

### Measurements

This code measures which share of the nodes each item reached, the share of duplicates, and the traffic. It checks an item once it is at least 10 seconds old, so that it has had time to spread.

```rust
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
```

### Config

The config has the same fields for every protocol, so two protocols can run with the same one. Values for one protocol, such as the fanout, are set in the other parts of the experiment.

```rust
let config = Config {
    seed: 1,                // the same seed gives the same run
    nodes: 100,             // including the attackers
    attackers: 0.3,         // the share of attackers, here 30 nodes
    step: 1.0,              // the length of a step, in seconds
    measure_every: 60.0,    // the measurement period, a whole number of steps
    duration: 600.0,        // the length of the run
};
```

Nodes are numbered from 0, with the honest nodes first and the attackers last. The config lists them:

```rust
config.all_nodes()         // 0..100
config.honest_nodes()      // 0..70
config.attacker_nodes()    // 70..100
```

**Choosing the step length.** A step should be longer than a message exchange, because the answer arrives within the step. It should be no longer than the shortest interval that matters, such as the time between two pings. A measurement period must be a whole number of steps. Outages and random events are set in real time, so they stay the same on average when the step length changes. The individual events differ, so compare only runs with the same step length.

### Outages and run

The outages use the included rule `RandomOutages`, so they need no code of their own. The experiment puts everything together:

```rust
let experiment = Experiment {
    config,
    public: |_: &Config| Beacon { minute: 0, value: 0 }, // update_public sets the first value
    protocol: |config: &Config, id, _: &mut Rng| Gossip::new(id, config.nodes, 5),  // fanout 5
    outages: RandomOutages::new(0.2, 300.0),             // 20% offline, 5 minutes on average
    attack: DropItems { dropped: 0 },                    // attackers never pass items on
    application: Publish::new(10.0),                     // one item every 10 seconds on average
    measure: MeasureGossip::default(),                   // items that arrive, duplicates and traffic
};
let measurements = run(&experiment);

for m in &measurements {
    println!(
        "{:.0} s: reached {:.1}%, {:.1}% duplicates, {:.0} bytes/s per node",
        m.end, 100.0 * m.result.reached, 100.0 * m.result.duplicates, m.result.bytes_per_second,
    );
}
```

A run returns one `Measurement` per measurement period, here 10. These are the first two:

```text
60 s: reached 91.4%, 67.0% duplicates, 308 bytes/s per node
120 s: reached 95.1%, 66.8% duplicates, 306 bytes/s per node
```

## License

[MIT](LICENSE)
