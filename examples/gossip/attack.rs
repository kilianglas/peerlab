//! Attackers that never pass items on.

use crate::protocol::{Gossip, Item};
use peerlab::*;

#[derive(Clone)]
pub struct DropItems { pub dropped: u64 }                // shared by all attackers

impl Attack<Gossip> for DropItems {
    async fn receive(
        attacker: &Attacker<'_, Gossip, Self>, _from: NodeId, _item: Item,
    ) -> Option<Item> {
        attacker.change_shared(|all| all.dropped += 1);  // count it, but don't pass it on
        None
    }
}
