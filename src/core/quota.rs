//! How much a client may send and read. The meaning is that of the client quotas of Apache Kafka.
//! `Limits` knows which limit counts for a client, and `Meters` how much of it is used up.

use std::collections::HashMap;

/// How many seconds' worth a client may have at once after it was silent.
pub const SPARE: f64 = 1.0;

/// No client is told to wait longer than this, in milliseconds. What it owes beyond that stays on its meter.
pub const LONGEST: u64 = 30_000;

/// What a limit is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum What {
    /// Bytes that the client sends, per second.
    Produce,
    /// Bytes that the client reads, per second.
    Fetch,
    /// Time that the server works for the client, in percent of one thread.
    Requests,
    /// Partitions that the client creates or deletes, per second.
    Changes,
}

impl What {
    const ALL: [What; 4] = [What::Produce, What::Fetch, What::Requests, What::Changes];

    /// The name that clients know it by.
    pub fn name(self) -> &'static str {
        match self {
            What::Produce => "producer_byte_rate",
            What::Fetch => "consumer_byte_rate",
            What::Requests => "request_percentage",
            What::Changes => "controller_mutation_rate",
        }
    }

    pub fn from_name(name: &str) -> Option<What> {
        What::ALL.into_iter().find(|what| what.name() == name)
    }
}

/// The user or the client of an entity.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Part {
    /// Everybody without a limit of their own.
    Default,
    Name(Box<str>),
}

/// Whom a limit is for. `None` means that the entity does not name this part.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Entity {
    pub user: Option<Part>,
    pub client: Option<Part>,
}

/// Who shares one meter: everybody for whom these names are the same.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Key {
    pub user: Option<Box<str>>,
    pub client: Option<Box<str>>,
}

/// An `Option<Part>` that only borrows the name: not named, the default, or a name. It sorts the same way.
type Borrowed<'a> = Option<Option<&'a str>>;

fn borrowed(part: &Option<Part>) -> Borrowed<'_> {
    part.as_ref().map(|part| match part {
        Part::Default => None,
        Part::Name(name) => Some(&**name),
    })
}

/// All limits that are set.
#[derive(Default)]
pub struct Limits {
    /// Sorted, so that a search needs no copy of the names. Limits are read all the time and hardly ever change.
    list: Vec<(Entity, What, f64)>,
    version: u64,
}

impl Limits {
    /// Sets a limit, or takes it away with `None`. Says whether anything changed. A limit for nobody is refused, and
    /// so is a rate that is not above zero, because a debt would never be paid with it.
    pub fn set(&mut self, entity: Entity, what: What, rate: Option<f64>) -> bool {
        let nobody = entity.user.is_none() && entity.client.is_none();
        if nobody || rate.is_some_and(|rate| !rate.is_finite() || rate <= 0.0) {
            return false;
        }
        let place = self.place(borrowed(&entity.user), borrowed(&entity.client), what);
        match (place, rate) {
            (Ok(at), Some(rate)) if self.list[at].2 != rate => self.list[at].2 = rate,
            (Ok(at), None) => {
                self.list.remove(at);
            }
            (Err(at), Some(rate)) => self.list.insert(at, (entity, what, rate)),
            _ => return false,
        }
        self.version += 1;
        true
    }

    /// All limits, in an order that does not depend on when they were set.
    pub fn all(&self) -> impl Iterator<Item = (&Entity, What, f64)> {
        self.list.iter().map(|(entity, what, rate)| (entity, *what, *rate))
    }

    /// Goes up with every change, so that a connection can keep what it found until then.
    pub fn version(&self) -> u64 {
        self.version
    }

    /// The limit that counts for this client, and the key of its meter. The user decides first: a limit for the name
    /// goes before one for the default user, and that before one without a user. Among those that are equal in this,
    /// the client decides in the same way.
    pub fn find(&self, what: What, user: &str, client: &str) -> Option<(Key, f64)> {
        for by_user in [Some(Some(user)), Some(None), None] {
            for by_client in [Some(Some(client)), Some(None), None] {
                if let Ok(at) = self.place(by_user, by_client, what) {
                    // The real names, also under a default, because each of them gets the whole limit.
                    let key = Key { user: by_user.map(|_| user.into()), client: by_client.map(|_| client.into()) };
                    return Some((key, self.list[at].2));
                }
            }
        }
        None
    }

    /// Where this limit is in the list, or where it belongs if it is not there.
    fn place(&self, user: Borrowed<'_>, client: Borrowed<'_>, what: What) -> Result<usize, usize> {
        self.list.binary_search_by(|(entity, of, _)| {
            (borrowed(&entity.user), borrowed(&entity.client), *of).cmp(&(user, client, what))
        })
    }
}

/// What may still go under one limit. Times are milliseconds. The clock should only run forward: if it goes back, the
/// meter stands still until the clock is where it was.
pub struct Meter {
    /// Below zero it is a debt that the client has to wait for.
    left: f64,
    at: u64,
    /// The rate of the last use. It tells when the meter is full again.
    rate: f64,
}

impl Meter {
    /// A new meter is full, so that nobody waits for the first request.
    pub fn new(rate: f64, now: u64) -> Meter {
        Meter { left: rate * SPARE, at: now, rate }
    }

    /// Takes the amount and says how many milliseconds the client has to wait until it is paid for. Nothing is
    /// refused, because a request that is larger than a full meter would never get through. An amount of 0 only asks.
    pub fn take(&mut self, amount: f64, rate: f64, now: u64) -> u64 {
        self.rate = rate;
        self.left = self.left_at(now) - amount;
        // Not simply `now`: a clock that goes back would pay for the same time twice.
        self.at = self.at.max(now);
        // Without a debt this is not above zero, and as a `u64` it becomes 0.
        let wait = (-self.left * 1_000.0 / rate).ceil() as u64;
        wait.min(LONGEST)
    }

    fn left_at(&self, now: u64) -> f64 {
        let passed = now.saturating_sub(self.at) as f64;
        (self.left + passed * self.rate / 1_000.0).min(self.rate * SPARE)
    }

    fn is_full(&self, now: u64) -> bool {
        self.left_at(now) >= self.rate * SPARE
    }
}

/// The meters of all clients that have a limit.
#[derive(Default)]
pub struct Meters(HashMap<(What, Key), Meter>);

impl Meters {
    /// `Meter::take` on the meter of this key.
    pub fn take(&mut self, what: What, key: Key, amount: f64, rate: f64, now: u64) -> u64 {
        self.0.entry((what, key)).or_insert_with(|| Meter::new(rate, now)).take(amount, rate, now)
    }

    /// Removes every meter that is full again. It means the same as no meter, and clients that come only once would
    /// fill the memory with them.
    pub fn tidy(&mut self, now: u64) {
        self.0.retain(|_, meter| !meter.is_full(now));
        // The table would stay as large as it was in the largest crowd.
        self.0.shrink_to(self.0.len() * 2);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::Random;

    /// "*" is the default, and "" a part that is not named.
    fn entity(user: &str, client: &str) -> Entity {
        let part = |name: &str| match name {
            "" => None,
            "*" => Some(Part::Default),
            name => Some(Part::Name(name.into())),
        };
        Entity { user: part(user), client: part(client) }
    }

    fn key(user: &str, client: &str) -> Key {
        let part = |name: &str| (!name.is_empty()).then(|| name.into());
        Key { user: part(user), client: part(client) }
    }

    #[test]
    fn the_nearest_entity_counts() {
        let order = [
            (entity("ann", "app"), key("ann", "app")),
            (entity("ann", "*"), key("ann", "app")),
            (entity("ann", ""), key("ann", "")),
            (entity("*", "app"), key("ann", "app")),
            (entity("*", "*"), key("ann", "app")),
            (entity("*", ""), key("ann", "")),
            (entity("", "app"), key("", "app")),
            (entity("", "*"), key("", "app")),
        ];
        let mut limits = Limits::default();
        // These never count: they are for somebody else or about something else.
        limits.set(entity("ann", "web"), What::Fetch, Some(77.0));
        limits.set(entity("bob", "app"), What::Fetch, Some(88.0));
        limits.set(entity("ann", "app"), What::Produce, Some(99.0));
        // The last one first, so that the order of setting them cannot be the answer.
        for (at, (entity, _)) in order.iter().enumerate().rev() {
            assert!(limits.set(entity.clone(), What::Fetch, Some(at as f64 + 1.0)));
        }
        for (at, (entity, key)) in order.into_iter().enumerate() {
            assert_eq!(limits.find(What::Fetch, "ann", "app"), Some((key, at as f64 + 1.0)));
            assert!(limits.set(entity, What::Fetch, None));
        }
        assert_eq!(limits.find(What::Fetch, "ann", "app"), None);
        assert_eq!(limits.find(What::Produce, "ann", "app"), Some((key("ann", "app"), 99.0)));
    }

    #[test]
    fn who_shares_a_meter() {
        let mut limits = Limits::default();
        limits.set(entity("*", ""), What::Produce, Some(1.0));
        limits.set(entity("", "*"), What::Fetch, Some(1.0));
        let of = |what, user, client| limits.find(what, user, client).unwrap().0;
        // Under a limit for users each user has a meter, and all clients of the user share it.
        assert_ne!(of(What::Produce, "ann", "app"), of(What::Produce, "bob", "app"));
        assert_eq!(of(What::Produce, "ann", "app"), of(What::Produce, "ann", "web"));
        // Under a limit for clients it is the other way round.
        assert_ne!(of(What::Fetch, "ann", "app"), of(What::Fetch, "ann", "web"));
        assert_eq!(of(What::Fetch, "ann", "app"), of(What::Fetch, "bob", "app"));
        // A debt from sending does not hold up reading.
        let mut meters = Meters::default();
        assert_eq!(meters.take(What::Produce, key("ann", ""), 5_000.0, 1_000.0, 0), 4_000);
        assert_eq!(meters.take(What::Produce, key("ann", ""), 0.0, 1_000.0, 0), 4_000);
        assert_eq!(meters.take(What::Fetch, key("ann", ""), 0.0, 1_000.0, 0), 0);
    }

    #[test]
    fn only_a_change_counts_as_one() {
        let mut limits = Limits::default();
        for rate in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            assert!(!limits.set(entity("ann", ""), What::Fetch, Some(rate)));
        }
        assert!(!limits.set(entity("", ""), What::Fetch, Some(1.0)));
        assert!(!limits.set(entity("ann", ""), What::Fetch, None));
        assert_eq!((limits.version(), limits.all().count()), (0, 0));

        assert!(limits.set(entity("ann", ""), What::Fetch, Some(1.0)));
        assert!(!limits.set(entity("ann", ""), What::Fetch, Some(1.0)));
        assert!(limits.set(entity("ann", ""), What::Fetch, Some(2.0)));
        assert!(limits.set(entity("*", "app"), What::Produce, Some(3.0)));
        assert_eq!(limits.version(), 3);
        let all: Vec<_> = limits.all().collect();
        assert_eq!(all, [(&entity("*", "app"), What::Produce, 3.0), (&entity("ann", ""), What::Fetch, 2.0)]);

        let names = ["producer_byte_rate", "consumer_byte_rate", "request_percentage", "controller_mutation_rate"];
        assert_eq!(names.map(What::from_name), What::ALL.map(Some));
        assert_eq!(What::from_name("byte_rate"), None);
    }

    #[test]
    fn a_client_that_waits_gets_its_rate() {
        const TIME: u64 = 10 * 60_000;
        let mut random = Random(11);
        for rate in [0.5, 1_000.0, 123_456_789.0] {
            // The largest request in seconds' worth.
            for largest in [0.02, 1.0, 5.0] {
                let (mut meters, mut now, mut sent) = (Meters::default(), 0, 0.0);
                while now < TIME {
                    let amount = rate * largest * (random.draw() as f64 / u64::MAX as f64);
                    sent += amount;
                    let most = rate * (now as f64 / 1_000.0 + SPARE) + amount;
                    assert!(sent <= most * (1.0 + 1e-9), "{sent} instead of {most} after {now} ms at {rate}");
                    now += meters.take(What::Produce, key("ann", "app"), amount, rate, now);
                    // It may come at any time and must not give anything away.
                    meters.tidy(now);
                }
                let least = rate * TIME as f64 / 1_000.0 * 0.98;
                assert!(sent >= least, "{sent} instead of {least} at {rate}");
            }
        }
    }

    #[test]
    fn a_clock_that_goes_back_adds_nothing() {
        let mut meter = Meter::new(1_000.0, 10_000);
        assert_eq!(meter.take(1_500.0, 1_000.0, 10_000), 500);
        for now in [10_000, 4_000, 9_999, 10_000] {
            assert_eq!(meter.take(0.0, 1_000.0, now), 500);
        }
        assert_eq!(meter.take(0.0, 1_000.0, 10_499), 1);
        assert_eq!(meter.take(0.0, 1_000.0, 10_500), 0);
    }

    #[test]
    fn a_huge_request_is_paid_for_afterwards() {
        let mut meter = Meter::new(1_000.0, 0);
        assert_eq!(meter.take(100_000.0, 1_000.0, 0), LONGEST);
        assert_eq!(meter.take(0.0, 1_000.0, 30_000), LONGEST);
        assert_eq!(meter.take(0.0, 1_000.0, 90_000), 9_000);
        assert_eq!(meter.take(0.0, 1_000.0, 99_000), 0);
        // An hour of silence is not worth more than a second.
        assert_eq!(meter.take(1_500.0, 1_000.0, 3_600_000), 500);
    }

    #[test]
    fn a_new_rate_counts_at_once() {
        let mut meter = Meter::new(1_000.0, 0);
        // Of the 1,000 that were left only 100 stay.
        assert_eq!(meter.take(150.0, 100.0, 0), 500);
        // The debt of 50 stays too, but it is paid faster.
        assert_eq!(meter.take(0.0, 1_000.0, 0), 50);
    }

    #[test]
    fn only_full_meters_are_removed() {
        let mut meters = Meters::default();
        assert_eq!(meters.take(What::Fetch, key("ann", ""), 3_000.0, 1_000.0, 0), 2_000);
        assert_eq!(meters.take(What::Fetch, key("bob", ""), 500.0, 1_000.0, 0), 0);
        meters.tidy(499);
        assert_eq!(meters.0.len(), 2);
        meters.tidy(500);
        assert_eq!(meters.0.len(), 1);
        assert_eq!(meters.take(What::Fetch, key("ann", ""), 0.0, 1_000.0, 500), 1_500);
        meters.tidy(2_999);
        assert_eq!(meters.0.len(), 1);
        // An amount of 0 leaves a new meter full. After a crowd the memory is free again.
        assert_eq!(meters.take(What::Fetch, key("cid", ""), 0.0, 1_000.0, 3_000), 0);
        for name in 0..10_000 {
            meters.take(What::Fetch, key("", &name.to_string()), 0.0, 1_000.0, 3_000);
        }
        meters.tidy(3_000);
        assert_eq!((meters.0.len(), meters.0.capacity()), (0, 0));
    }
}
