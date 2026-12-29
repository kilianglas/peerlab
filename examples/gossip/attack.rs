//! Attackers that never pass items on.

use crate::protocol::{Gossip, Item};
use peerlab::*;

#[derive(Clone)]
pub struct DropItems { pub dropped: u64 }                // shared by all attackers

impl Attack<Gossip> for DropItems {
    fn receive(attacker: &mut Attacker<Gossip, Self>, _from: NodeId, _item: Item) -> Option<Item> {
        attacker.shared().dropped += 1;                  // count it, but don't pass it on
        None
    }
}
