//! One honest node: it passes each new item on to 5 other nodes in the next step.

use peerlab::*;
use std::collections::HashSet;

#[derive(Clone, Copy)]
pub struct Item(pub usize);                              // the number of the item

#[derive(Default)]
pub struct Counts { pub received: u64, pub duplicates: u64 }  // what each node counts

pub struct Beacon { pub minute: u64, pub value: u64 }    // a public random value

pub struct Gossip {
    view: Vec<NodeId>,                                   // all other nodes
    fanout: usize,                                       // how many of them get each item
    pub seen: HashSet<usize>,
    to_forward: Vec<(Item, f64)>,
}

impl Gossip {
    pub fn new(id: NodeId, nodes: usize, fanout: usize) -> Self {
        let view = (0..nodes).filter(|&other| other != id).collect();
        Gossip { view, fanout, seen: HashSet::new(), to_forward: vec![] }
    }
    pub fn store(node: &Node<'_, Self>, item: Item) -> bool {  // returns whether the item is new
        let now = node.now();
        let new = node.state().seen.insert(item.0);
        if new { node.state().to_forward.push((item, now)); }
        new
    }
    fn choose_peers(node: &Node<'_, Self>) -> Vec<NodeId> {  // the beacon decides, new peers in every step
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

    async fn receive(node: &Node<'_, Self>, _from: NodeId, item: Item) -> Option<Item> {
        let new = Gossip::store(node, item);
        node.metrics().received += 1;
        if !new { node.metrics().duplicates += 1; }
        None                                             // no answer
    }

    async fn step(node: &Node<'_, Self>) {
        let now = node.now();
        let peers = Gossip::choose_peers(node);
        let items = std::mem::take(&mut node.state().to_forward);
        for (item, received) in items {
            if received == now {                         // arrived in this step: wait for the next
                node.state().to_forward.push((item, received));
                continue;
            }
            for &peer in &peers {
                node.send(peer, item);
            }
        }
    }
}
