//! Gives every node a random key and a full routing table before the run.

use crate::protocol::{Contact, Key};
use peerlab::*;

/// All nodes, sorted by key.
pub struct AllNodes(Vec<Contact>);

impl AllNodes {
    pub fn new(config: &Config) -> Self {
        let mut nodes: Vec<_> =
            config.all_nodes().map(|id| Contact { id, key: Self::key(config, id) }).collect();
        nodes.sort_unstable_by_key(|contact| contact.key);
        AllNodes(nodes)
    }
    pub fn key(config: &Config, id: NodeId) -> Key {
        Rng::new(config.seed, "key", &[id as u64]).next()
    }
    pub fn attackers(&self, config: &Config) -> Vec<Contact> {
        self.0.iter().copied().filter(|c| config.attacker_nodes().contains(&c.id)).collect()
    }
    /// Bucket `i` gets up to `k` random nodes whose keys share exactly the first `i` bits with `key`.
    pub fn buckets(&self, key: Key, k: usize, rng: &mut Rng) -> Vec<Vec<Contact>> {
        (0..Key::BITS).map(|shared| {
            let bit = 1 << (Key::BITS - 1 - shared);
            let first = (key ^ bit) & !(bit - 1);        // the smallest key of this bucket
            let last = first | (bit - 1);
            let from = self.0.partition_point(|c| c.key < first);
            let to = self.0.partition_point(|c| c.key <= last);
            pick(&self.0[from..to], k, rng)
        }).collect()
    }
}

/// `count` random contacts, or all if there aren't more.
fn pick(contacts: &[Contact], count: usize, rng: &mut Rng) -> Vec<Contact> {
    if contacts.len() <= count { return contacts.to_vec(); }
    let mut picked: Vec<Contact> = vec![];
    while picked.len() < count {
        let contact = contacts[rng.below(contacts.len())];
        if !picked.contains(&contact) { picked.push(contact); }
    }
    picked
}
