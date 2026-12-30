//! Users that look up random keys at random honest nodes.

use crate::protocol::{Found, Kademlia, Key};
use peerlab::*;

#[derive(Clone, Debug)]
pub struct Lookup { pub from: NodeId, pub target: Key, pub found: Found }

#[derive(Clone)]
pub struct Lookups { per_second: f64, targets: Rng, pub done: Vec<Lookup> }

impl Lookups {
    pub fn new(per_second: f64, seed: u64) -> Self {
        Lookups { per_second, targets: Rng::new(seed, "targets", &[]), done: vec![] }
    }
}

impl Application<Kademlia> for Lookups {
    fn use_network(&mut self, net: &mut Network<Kademlia>) {
        let calls: Vec<(NodeId, Key)> =
            (0..net.events(self.per_second)).map(|_| (net.pick(), self.targets.next())).collect();
        let found = net.call_all(calls.clone(), |node, target| async move {
            Kademlia::lookup(&node, target).await
        });
        let done = calls.into_iter().zip(found);
        self.done.extend(done.map(|((from, target), found)| Lookup { from, target, found }));
    }
}
