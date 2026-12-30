//! Attackers that answer only with attackers.

use crate::protocol::{closest_of_sorted, Contact, Kademlia, Message};
use peerlab::*;

#[derive(Clone)]
pub struct Collude { pub attackers: Vec<Contact> }       // all attackers, sorted by key

impl Attack<Kademlia> for Collude {
    async fn receive(
        attacker: &Attacker<'_, Kademlia, Self>, _from: NodeId, message: Message,
    ) -> Option<Message> {
        let Message::FindNode(target) = message else { return None };
        let k = attacker.node.state().k;
        Some(Message::Nodes(closest_of_sorted(&attacker.shared().attackers, target, k)))
    }
}
