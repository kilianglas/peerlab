//! Users that look up random keys at random honest nodes.

use crate::protocol::{Found, Kademlia, Key};
use peerlab::*;

#[derive(Clone, Debug)]
pub struct Lookup { pub from: NodeId, pub target: Key, pub found: Found }

#[derive(Clone)]
pub struct Lookups { per_second: f64, targets: Option<Rng>, pub done: Vec<Lookup> }

impl Lookups {
    pub fn new(per_second: f64) -> Self {
        Lookups { per_second, targets: None, done: vec![] }
    }
}

impl Application<Kademlia> for Lookups {
    fn use_network(&mut self, net: &mut Network<Kademlia>) {
        let seed = net.config().seed;
        let targets = self.targets.get_or_insert_with(|| Rng::new(seed, "targets", &[]));
        let calls: Vec<(NodeId, Key)> =
            (0..net.events(self.per_second)).map(|_| (net.pick(), targets.next())).collect();
        let found = net.call_all(calls.clone(), |node, target| async move {
            Kademlia::lookup(&node, target).await
        });
        let done = calls.into_iter().zip(found);
        self.done.extend(done.map(|((from, target), found)| Lookup { from, target, found }));
    }
}
