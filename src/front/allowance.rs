//! What the client of a connection may still use, if somebody has set limits.
use super::Front;
use crate::core::quota::{Meter, What};
use std::sync::{Arc, Mutex};

/// What is counted here. How many topics a client may make is up to the core.
const COUNTED: [What; 3] = [What::Produce, What::Fetch, What::Requests];

/// A step is about a quarter of a microsecond, and time is limited in percent of one thread.
const PERCENT: f64 = 0.25e-6 * 100.0;

pub struct Allowance {
    /// The limits that this was found in, and the client that it was found for.
    version: u64,
    client: Box<str>,
    /// For each thing in `COUNTED` the meter and the rate, if there is a limit.
    meters: [Option<(Arc<Mutex<Meter>>, f64)>; 3],
}

impl Allowance {
    pub(super) fn new(user: &str, client: &str, front: &Front) -> Allowance {
        let meters = COUNTED.map(|what| {
            let (key, rate) = front.limits.find(what, user, client)?;
            Some((front.directory.meter(what, key, rate, front.now), rate))
        });
        Allowance { version: front.limits.version(), client: client.into(), meters }
    }

    pub(super) fn client(&self) -> &str {
        &self.client
    }

    /// Whether this is still what counts for a client with this name.
    pub(super) fn is_for(&self, client: &str, front: &Front) -> bool {
        self.version == front.limits.version() && *self.client == *client
    }

    fn limit(&self, what: What) -> Option<&(Arc<Mutex<Meter>>, f64)> {
        self.meters[COUNTED.iter().position(|c| *c == what)?].as_ref()
    }

    /// Takes an amount, and says how many milliseconds pass until it is paid for.
    pub(super) fn take(&self, what: What, amount: f64, front: &Front) -> u64 {
        let Some((meter, rate)) = self.limit(what) else { return 0 };
        meter.lock().unwrap().take(amount, *rate, front.now.steady as u64)
    }

    /// The same for steps that somebody has worked for the client. They are below zero if it had paid for too many.
    pub(super) fn work(&self, steps: isize, front: &Front) -> u64 {
        self.take(What::Requests, steps as f64 * PERCENT, front)
    }

    /// Whether the time that somebody works for the client is limited.
    pub(super) fn is_timed(&self) -> bool {
        self.limit(What::Requests).is_some()
    }

    /// So many bytes come with one answer at most: those of one second. A slow consumer gets a few records often, and not many after a minute of
    /// silence.
    pub(super) fn most(&self) -> usize {
        self.limit(What::Fetch).map_or(usize::MAX, |(_, rate)| (*rate as usize).max(1))
    }
}
