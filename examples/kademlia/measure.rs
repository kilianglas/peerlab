//! How often lookups find the closest honest node, how many attackers they return, and what they cost.

use crate::application::{Lookup, Lookups};
use crate::protocol::Kademlia;
use peerlab::*;
use serde::Serialize;

#[derive(Clone, Default)]
pub struct MeasureLookups { measured: usize }            // how many lookups are measured already

#[derive(Serialize, Clone, Debug)]
pub struct Outcome {
    pub lookups: usize,
    pub found_closest: f64,                              // share of lookups with the closest honest node
    pub attackers: f64,                                  // average share of attackers in a result
    pub rounds: f64,                                     // per lookup
    pub requests: f64,                                   // per lookup
}

/// Whether the result has the honest node closest to the target. The node that asks doesn't count.
fn found_closest(net: &Network<Kademlia>, lookup: &Lookup) -> bool {
    let others = net.config().honest_nodes().filter(|&id| id != lookup.from);
    let best = others.min_by_key(|&id| net.state(id).key ^ lookup.target);
    lookup.found.closest.iter().any(|contact| Some(contact.id) == best)
}

fn attackers(net: &Network<Kademlia>, lookup: &Lookup) -> f64 {
    let nodes = &lookup.found.closest;
    let attackers = nodes.iter().filter(|contact| net.is_attacker(contact.id)).count();
    attackers as f64 / nodes.len().max(1) as f64
}

impl<A> Measure<Kademlia, A, Lookups> for MeasureLookups {
    type Result = Outcome;

    fn measure(&mut self, net: &Network<Kademlia>, _: &mut [()], _: &A, lookups: &Lookups) -> Outcome {
        let new = &lookups.done[self.measured..];
        self.measured = lookups.done.len();
        let average = |value: &dyn Fn(&Lookup) -> f64| new.iter().map(value).sum::<f64>() / new.len() as f64;
        Outcome {
            lookups: new.len(),
            found_closest: average(&|lookup| found_closest(net, lookup) as u64 as f64),
            attackers: average(&|lookup| attackers(net, lookup)),
            rounds: average(&|lookup| lookup.found.rounds as f64),
            requests: average(&|lookup| lookup.found.requests as f64),
        }
    }
}
