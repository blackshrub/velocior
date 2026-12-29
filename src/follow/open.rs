//! Which transaction at the source holds up the copy. Only what is decided there comes here: whoever guesses how a transaction ends loses
//! records, or keeps half of them.
use super::{copy::Part, link::Link, *};

/// Kafka has both requests since 3.0. Without them the transaction has no name here.
const PRODUCERS: i16 = 0;
const TRANSACTIONS: i16 = 0;
/// So many looks at the source without a change, 15 minutes: Kafka lets no transaction take longer, unless that was set. This one hangs.
const LOOKS: u32 = 90;

/// Since when a partition waits, where, and whether somebody was told.
pub(super) struct Held {
    at: i64,
    since: Instant,
    said: bool,
}

/// A partition that waits for a transaction.
pub(super) struct Waits {
    topic: String,
    partition: i32,
    offset: i64,
    /// How many other partitions wait too.
    others: usize,
    producer: Option<i64>,
    name: Option<String>,
    /// The source lets a tool end a transaction. Redpanda does not.
    tool: bool,
}

impl Waits {
    fn text(&self, source: &str) -> String {
        let Waits { topic, partition, offset, others, .. } = self;
        let who = match (&self.name, self.producer) {
            (Some(name), _) => format!(" (transactional.id {name})"),
            (_, Some(producer)) => format!(" (producer {producer})"),
            _ => String::new(),
        };
        let others = match others {
            0 => String::new(),
            1 => ", and 1 other partition waits too".into(),
            n => format!(", and {n} other partitions wait too"),
        };
        let end = if self.tool {
            format!(
                "end the transaction: kafka-transactions.sh --bootstrap-server {source} abort --topic {topic} \
                 --partition {partition} --start-offset {offset}"
            )
        } else {
            "the source ends the transaction once its timeout is over".into()
        };
        format!(
            "topic {topic} partition {partition} waits at offset {offset} for a transaction that is still open there{who}{others}. \
             If its program does not come back, {end}"
        )
    }
}

/// Where a partition has a transaction that is not decided, if everything before it is here: `stable` is the end for readers of committed
/// records, `end` the one of all, and `from` where the copy goes on.
pub(super) fn undecided(stable: i64, end: i64, from: i64) -> Option<i64> {
    ((0..end).contains(&stable) && from >= stable).then_some(stable)
}

impl Following {
    /// Notes where a partition waits for a transaction, or that it goes on.
    pub(super) fn hold(&self, p: &Part, at: Option<i64>) {
        let mut held = self.held.lock().unwrap();
        if at.is_none() && held.is_empty() {
            return;
        }
        let key = (p.topic.clone(), p.index);
        match at {
            Some(at) if held.get(&key).is_some_and(|h| h.at == at) => {}
            Some(at) => _ = held.insert(key, Held { at, since: Instant::now(), said: false }),
            None => _ = held.remove(&key),
        }
    }

    /// What to say about a transaction that hangs, once for each. The next one comes up when this one has ended.
    pub(super) fn what_hangs(&self) -> Option<String> {
        let w = self.waits(self.look * LOOKS)?;
        let new = |h: &mut Held| h.at == w.offset && !std::mem::replace(&mut h.said, true);
        let new = self.held.lock().unwrap().get_mut(&(w.topic.clone(), w.partition)).is_some_and(new);
        new.then(|| self.why(w))
    }

    /// Names the transaction, if the source does, and the way to end it.
    pub(super) fn why(&self, mut w: Waits) -> String {
        // The offset alone is enough to end it.
        self.ask_who(&mut w).ok();
        w.text(&self.source)
    }

    /// The first partition that has waited for so long.
    pub(super) fn waits(&self, long: Duration) -> Option<Waits> {
        let held = self.held.lock().unwrap();
        let mut all = held.iter().filter(|(_, h)| h.since.elapsed() >= long);
        let ((topic, partition), h) = all.next()?;
        let (topic, partition, offset, others) = (topic.clone(), *partition, h.at, all.count());
        Some(Waits { topic, partition, offset, others, producer: None, name: None, tool: true })
    }

    fn ask_who(&self, w: &mut Waits) -> io::Result<()> {
        use describe_producers_request::TopicRequest;
        use metadata_request::MetadataRequestTopic;
        let (mut there, mut buf) = (Link::new(&self.source)?, Vec::new());
        there.say(&ApiVersionsRequest::default(), 0)?;
        let r: ApiVersionsResponse<'_> = there.hear(&mut buf, 0)?;
        w.tool = r.api_keys.iter().any(|k| k.api_key == WriteTxnMarkersRequest::KEY);
        let topics = Some(vec![MetadataRequestTopic { name: Some(&w.topic), ..Default::default() }]);
        there.say(&MetadataRequest { topics, ..Default::default() }, METADATA)?;
        let r: MetadataResponse<'_> = there.hear(&mut buf, METADATA)?;
        let parts = r.topics.iter().flat_map(|t| &t.partitions);
        let Some(first) = parts.filter(|p| p.partition_index == w.partition).find_map(|p| leader(&r, p.leader_id))
        else {
            return Ok(());
        };
        let (mut link, mut buf) = (Link::new(&first)?, Vec::new());
        let topics = vec![TopicRequest { name: &w.topic, partition_indexes: vec![w.partition] }];
        link.say(&DescribeProducersRequest { topics }, PRODUCERS)?;
        let found: DescribeProducersResponse<'_> = link.hear(&mut buf, PRODUCERS)?;
        let mut all = found.topics.iter().flat_map(|t| &t.partitions).flat_map(|p| &p.active_producers);
        let Some(producer) = all.find(|p| p.current_txn_start_offset == w.offset).map(|p| p.producer_id) else {
            return Ok(());
        };
        w.producer = Some(producer);
        // Each server knows only the transactions that it looks after. One that does not answer may not be the one.
        w.name = r.brokers.iter().filter_map(address).find_map(|address| name(&address, producer).ok()?);
        Ok(())
    }
}

/// The name of this producer, if the server at this address looks after its transactions.
fn name(address: &str, producer: i64) -> io::Result<Option<String>> {
    let (mut link, mut buf) = (Link::new(address)?, Vec::new());
    let ask = ListTransactionsRequest { producer_id_filters: vec![producer], ..Default::default() };
    link.say(&ask, TRANSACTIONS)?;
    let r: ListTransactionsResponse<'_> = link.hear(&mut buf, TRANSACTIONS)?;
    let mut all = r.transaction_states.iter();
    Ok(all.find(|t| t.producer_id == producer).map(|t| shown(t.transactional_id)))
}

/// Some client at the source chose this name, and here it goes to a terminal.
fn shown(name: &str) -> String {
    let some: String = name.chars().take(250).collect();
    some.escape_debug().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_hangs_is_said_once() {
        // Nobody is there, so nobody names the transaction.
        let f = start(([127, 0, 0, 1], 1).into(), "127.0.0.1:1".into(), "word".into(), Duration::ZERO).unwrap();
        let part = |index| Part::new("orders".into(), index, Default::default());
        let (one, two) = (part(1), part(2));
        let mut said = 0;
        let mut lines = |f: &Following| {
            said += (0..3).filter_map(|_| f.what_hangs()).count();
            said
        };
        assert_eq!(lines(&f), 0);
        f.hold(&two, Some(7));
        f.hold(&one, Some(5));
        assert_eq!(lines(&f), 1);
        let w = f.waits(Duration::ZERO).unwrap();
        assert_eq!((w.partition, w.offset, w.others), (1, 5, 1));
        assert!(f.why(w).contains("still open there, and 1 other partition waits too. If"));
        let w = Waits { tool: false, others: 0, producer: Some(4), ..f.waits(Duration::ZERO).unwrap() };
        assert!(w.text("a:1").ends_with("there (producer 4). If its program does not come back, the source ends the transaction once its timeout is over"));
        // The same transaction for longer, and then the next one.
        let since = |f: &Following| f.held.lock().unwrap()[&("orders".to_string(), 1)].since;
        let first = since(&f);
        f.hold(&one, Some(5));
        assert_eq!((since(&f), lines(&f)), (first, 1));
        assert!(f.waits(Duration::from_secs(3600)).is_none());
        f.hold(&one, Some(9));
        assert!(since(&f) > first && lines(&f) == 2);
        f.hold(&one, None);
        assert_eq!((lines(&f), f.waits(Duration::ZERO).unwrap().partition), (3, 2));
        f.hold(&two, None);
        assert!(f.waits(Duration::ZERO).is_none() && f.held.lock().unwrap().is_empty(), "nothing stays behind");
        // With the usual time between two looks it is too early to say anything.
        let f = start(([127, 0, 0, 1], 1).into(), "127.0.0.1:1".into(), "word".into(), LOOK).unwrap();
        f.hold(&one, Some(6));
        assert!(f.what_hangs().is_none());
    }

    #[test]
    fn a_name_from_the_source_does_nothing_to_a_terminal() {
        assert_eq!(shown("bills-\u{e9}\u{1b}[2J\n"), "bills-\u{e9}\\u{1b}[2J\\n");
        assert_eq!(shown(&"x".repeat(30_000)).len(), 250);
    }

    #[test]
    fn only_what_is_open_and_next_holds_up_the_copy() {
        for (stable, end, from, is) in
            [(5, 9, 5, Some(5)), (5, 9, 4, None), (9, 9, 9, None), (0, 1, 0, Some(0)), (-1, 9, 3, None)]
        {
            assert_eq!(undecided(stable, end, from), is, "{stable} {end} {from}");
        }
    }
}
