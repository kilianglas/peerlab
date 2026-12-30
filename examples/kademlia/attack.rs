//! Attackers that answer only with other attackers.

use crate::protocol::{closest, Contact, Kademlia, Message};
use peerlab::*;

#[derive(Clone)]
pub struct Collude { pub attackers: Vec<Contact> }       // all attackers know each other

impl Attack<Kademlia> for Collude {
    async fn receive(
        attacker: &Attacker<'_, Kademlia, Self>, _from: NodeId, message: Message,
    ) -> Option<Message> {
        let Message::FindNode(target) = message else { return None };
        let k = attacker.node.state().k;
        Some(Message::Nodes(closest(attacker.shared().attackers.iter().copied(), target, k)))
    }
}
