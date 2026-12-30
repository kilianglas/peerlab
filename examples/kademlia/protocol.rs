//! One honest node: it answers from a fixed routing table, and looks up the nodes closest to a key.

use peerlab::*;
use std::collections::BTreeMap;

pub type Key = u64;                                      // real networks use 160 or 256 bits

#[derive(Clone, Copy, PartialEq, Debug)]
pub struct Contact { pub id: NodeId, pub key: Key }      // the address and the key of a node

pub enum Message { FindNode(Key), Nodes(Vec<Contact>) }

pub struct Kademlia {
    pub key: Key,
    pub buckets: Vec<Vec<Contact>>,                      // one for each length of the shared prefix
    pub k: usize,                                        // the size of buckets, answers and results
    pub alpha: usize,                                    // how many nodes a lookup asks at the same time
}

/// What a lookup returns.
#[derive(Clone, Debug)]
pub struct Found {
    pub closest: Vec<Contact>,                           // the k closest nodes that answered
    pub round_trips: u64,                                // how often the lookup waited for answers
    pub requests: u64,
}

/// The `count` contacts closest to the target, the closest one first.
pub fn closest(contacts: impl IntoIterator<Item = Contact>, target: Key, count: usize) -> Vec<Contact> {
    let mut contacts: Vec<_> = contacts.into_iter().collect();
    let distance = |contact: &Contact| contact.key ^ target;
    if contacts.len() > count {
        contacts.select_nth_unstable_by_key(count, distance);
        contacts.truncate(count);
    }
    contacts.sort_unstable_by_key(distance);
    contacts
}

/// Like `closest`, but faster for contacts that are sorted by key.
pub fn closest_of_sorted(contacts: &[Contact], target: Key, count: usize) -> Vec<Contact> {
    let mut near = contacts;                             // those that share the first bits with the target
    for bit in (0..Key::BITS).rev() {
        let (zeros, ones) = near.split_at(near.partition_point(|c| c.key >> bit & 1 == 0));
        let same = if target >> bit & 1 == 0 { zeros } else { ones };
        if same.len() < count { break; }
        near = same;
    }
    closest(near.iter().copied(), target, count)
}

#[derive(PartialEq)]
enum Status { New, Answered, Silent }

impl Kademlia {
    fn closest_known(&self, target: Key) -> Vec<Contact> {
        closest(self.buckets.iter().flatten().copied(), target, self.k)
    }

    /// Asks closer and closer nodes, until the k closest ones that it knows have answered.
    /// If no closer node was found, it asks all that are left of the k closest at the same time.
    pub async fn lookup(node: &Node<'_, Self>, target: Key) -> Found {
        let (k, alpha, table) = {
            let state = node.state();
            (state.k, state.alpha, state.buckets.concat())
        };
        let mut known: BTreeMap<Key, (Contact, Status)> =  // sorted by the distance to the target
            table.into_iter().map(|c| (c.key ^ target, (c, Status::New))).collect();
        let (mut round_trips, mut requests, mut at_once) = (0, 0, alpha);
        loop {
            let best = known.keys().next().copied();
            let candidates = known.values().filter(|(_, status)| *status != Status::Silent).take(k);
            let next: Vec<Contact> =
                candidates.filter(|(_, status)| *status == Status::New).take(at_once).map(|(c, _)| *c).collect();
            if next.is_empty() { break; }
            round_trips += 1;
            requests += next.len() as u64;
            let answers = node.request_all(next.iter().map(|c| (c.id, Message::FindNode(target)))).await;
            for (asked, answer) in next.iter().zip(answers) {
                let (status, nodes) = match answer {
                    Some(Message::Nodes(nodes)) => (Status::Answered, nodes),
                    _ => (Status::Silent, vec![]),
                };
                known.insert(asked.key ^ target, (*asked, status));
                for contact in nodes.into_iter().take(k).filter(|c| c.id != node.id) {
                    known.entry(contact.key ^ target).or_insert((contact, Status::New));
                }
            }
            at_once = if known.keys().next().copied() == best { k } else { alpha };
        }
        let answered = known.into_values().filter(|(_, status)| *status == Status::Answered);
        Found { closest: answered.take(k).map(|(c, _)| c).collect(), round_trips, requests }
    }
}

impl Protocol for Kademlia {
    type Message = Message;
    type Metrics = ();
    type Public = ();

    fn describe(message: &Message) -> (&'static str, u64) {  // sizes with UDP headers and 256-bit keys
        match message {
            Message::FindNode(_) => ("find_node", 28 + 32 + 32),              // sender and target
            Message::Nodes(nodes) => ("nodes", 28 + 32 + 38 * nodes.len() as u64),  // key, IP address and port
        }
    }

    async fn step(_: &Node<'_, Self>) {}                 // the tables are fixed, so there is no upkeep

    async fn receive(node: &Node<'_, Self>, _from: NodeId, message: Message) -> Option<Message> {
        match message {
            Message::FindNode(target) => Some(Message::Nodes(node.state().closest_known(target))),
            Message::Nodes(_) => None,                   // nodes only come as an answer
        }
    }
}
