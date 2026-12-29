//! Users that publish items at random nodes.

use crate::protocol::{Gossip, Item};
use peerlab::*;

#[derive(Clone)]
pub struct Publish { every: f64, pub times: Vec<f64> }

impl Publish {
    pub fn new(every: f64) -> Self { Publish { every, times: vec![] } }
}

impl Application<Gossip> for Publish {
    fn use_network(&mut self, net: &mut Network<Gossip>) {
        for _ in 0..net.events(1.0 / self.every) {       // at random times
            let item = Item(self.times.len());
            self.times.push(net.now());
            let author = net.pick();
            net.call(author, |node| async move { Gossip::store(&node, item) });
        }
    }
}
