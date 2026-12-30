//! How often lookups find the closest honest node, how many attackers they return, and what they cost.

use crate::application::{Lookup, Lookups};
use crate::protocol::{closest_of_sorted, Contact, Kademlia};
use peerlab::*;
use serde::Serialize;

#[derive(Clone, Default)]
pub struct MeasureLookups { measured: usize }            // how many lookups are measured already

#[derive(Serialize, Clone, Debug)]
pub struct Outcome {
    pub lookups: usize,
    pub found_closest: f64,                              // share of lookups with the closest honest node
    pub attackers: f64,                                  // share of attackers in all results together
    pub round_trips: f64,                                // per lookup
    pub requests: f64,                                   // per lookup
}

impl<A> Measure<Kademlia, A, Lookups> for MeasureLookups {
    type Result = Outcome;

    fn measure(&mut self, net: &Network<Kademlia>, _: &mut [()], _: &A, lookups: &Lookups) -> Outcome {
        let new = &lookups.done[self.measured..];
        self.measured = lookups.done.len();
        let mut honest: Vec<Contact> =
            net.config().honest_nodes().map(|id| Contact { id, key: net.state(id).key }).collect();
        honest.sort_unstable_by_key(|contact| contact.key);
        let found_closest = |lookup: &Lookup| {          // the node that asks doesn't count
            let best = closest_of_sorted(&honest, lookup.target, 2).into_iter().find(|c| c.id != lookup.from);
            best.is_some_and(|best| lookup.found.closest.contains(&best))
        };
        let returned = || new.iter().flat_map(|lookup| &lookup.found.closest);
        let attackers = returned().filter(|contact| net.is_attacker(contact.id)).count();
        let per_lookup = |total: u64| total as f64 / new.len() as f64;
        Outcome {
            lookups: new.len(),
            found_closest: per_lookup(new.iter().filter(|lookup| found_closest(lookup)).count() as u64),
            attackers: attackers as f64 / returned().count() as f64,
            round_trips: per_lookup(new.iter().map(|lookup| lookup.found.round_trips).sum()),
            requests: per_lookup(new.iter().map(|lookup| lookup.found.requests).sum()),
        }
    }
}
