//! Which share of the nodes each item reached, the share of duplicates, and the traffic.

use crate::application::Publish;
use crate::protocol::{Counts, Gossip};
use peerlab::*;

#[derive(Clone, Default)]
pub struct MeasureGossip { measured: usize }             // how many items are measured already

#[derive(Debug)]
pub struct Outcome { pub reached: f64, pub duplicates: f64, pub bytes_per_second: f64 }

impl<A> Measure<Gossip, A, Publish> for MeasureGossip {
    type Result = Outcome;

    fn measure(&mut self, net: &Network<Gossip>, metrics: &mut [Counts], _: &A, publish: &Publish)
        -> Outcome
    {
        let (mut reached, mut expected) = (0, 0);
        while self.measured < publish.times.len() {
            if net.now() - publish.times[self.measured] < 10.0 { break; }    // still spreading
            for id in net.honest_online() {
                reached += net.state(id).seen.contains(&self.measured) as u64;
                expected += 1;
            }
            self.measured += 1;
        }
        let (mut received, mut duplicates) = (0, 0);
        for counts in metrics {
            let counts = std::mem::take(counts);         // read and reset
            received += counts.received;
            duplicates += counts.duplicates;
        }
        Outcome {
            reached: reached as f64 / expected as f64,
            duplicates: duplicates as f64 / received as f64,
            bytes_per_second: net.traffic().bytes_per_second_of("item"),
        }
    }
}
