//! What tools ask about transactions and producers. There can be hundreds of thousands of them, so the core tells them bit by bit, and
//! everybody else gets their answers in between.
use super::{Front, HEAVY, Permit, Slow, State, about::answer};
use crate::{
    core::{
        Address, Answer, Ask, Event, Peer, Reply,
        access::{Action, Kind},
        groups::patterns,
        look::{Look, MOST, Rest, Told, Writer},
        transactions::{STATES, Shown},
    },
    hash::Map,
    protocol::{
        error::Error,
        messages::*,
        request::{Body, Request},
        wire::Uuid,
    },
};
use regex_lite::Regex;
use std::{
    collections::{BTreeMap, hash_map::Entry},
    sync::Arc,
};

/// How large a pattern may become. A name can have 32,000 bytes, and to match one takes time for each byte and each part of the pattern.
const PATTERN: usize = 1 << 14;
/// So many bytes a helper compares with a pattern until others get their turn.
const TURN: usize = 16 << 10;

/// Names for transactions, as far as the core has told them.
pub struct Names {
    permit: Permit,
    request: Request,
    pattern: Option<Regex>,
    /// What the request wants to see, if it says so.
    producers: Vec<i64>,
    states: Vec<&'static str>,
    found: Vec<Shown>,
}

/// The producers of some partitions, as far as the core has told them.
pub struct Writers {
    request: Request,
    /// For each partition that the request names: its number in `found`.
    results: Vec<Result<u32, Error>>,
    slots: Arc<Map<u64, u32>>,
    found: Vec<(u32, Writer)>,
}

/// What transactions are at, as far as the core has told it.
pub struct Described {
    permit: Permit,
    request: Request,
    /// For each name that the request has: its number in `found`.
    results: Vec<Result<usize, Error>>,
    names: Arc<[Box<str>]>,
    found: Vec<Told>,
}

impl Front {
    pub(super) fn describe_transactions(&mut self, from: Address, peer: &Arc<Peer>, request: Request) -> State {
        let Body::DescribeTransactions(r) = request.body() else { unreachable!() };
        let permit = self.permit(peer);
        let (pass, mut names) = (permit.pass(), Vec::<Box<str>>::new());
        let mut seen = Map::with_hasher(self.settings.hashes());
        let results = r.transactional_ids.iter().map(|&name| {
            if !pass.may(Action::Describe, Kind::Transaction, name) {
                return Err(Error::TransactionNotAllowed);
            }
            // If a name could come twice, a small question could have an answer without end.
            if name.is_empty() || seen.insert(name, ()).is_some() {
                return Err(Error::InvalidRequest);
            }
            names.push(name.into());
            Ok(names.len() - 1)
        });
        let results = results.collect();
        let all = Box::new(Described { results, names: names.into(), found: Vec::new(), permit, request });
        if all.names.is_empty() {
            return self.write(from, all.results.len() > HEAVY * self.piece, move || all.told());
        }
        self.events.push(Event::Ask(from, Ask::Look(Look::Transactions(all.names.clone(), (0, None)))));
        State::Transactions(all)
    }

    /// The core has told what some more transactions are at.
    pub(super) fn described(
        &mut self,
        to: Address,
        mut all: Box<Described>,
        list: Vec<Told>,
        rest: Option<Rest>,
    ) -> State {
        self.spent += list.len() / 8;
        for mut one in list {
            match all.found.last_mut().filter(|last| last.name == one.name) {
                Some(last) if one.goes_on => {
                    last.now = one.now;
                    last.parts.append(&mut one.parts);
                }
                // Another transaction has begun in the meantime.
                Some(last) => *last = one,
                None => all.found.push(one),
            }
        }
        if let Some(rest) = rest {
            self.events.push(Event::Ask(to, Ask::Look(Look::Transactions(all.names.clone(), rest))));
            return State::Transactions(all);
        }
        let parts = all.found.iter().flat_map(|t| &t.parts).map(|p| 4 + p.1.len() / 8).sum::<usize>();
        self.write(to, all.results.len() + parts > HEAVY * self.piece, move || all.told())
    }

    pub(super) fn list_transactions(&mut self, from: Address, peer: &Arc<Peer>, request: Request) -> State {
        let Body::ListTransactions(r) = request.body() else { unreachable!() };
        let pattern = match r.transactional_id_pattern.filter(|text| !text.is_empty()) {
            None => None,
            Some(text) => match patterns::compile(text, PATTERN) {
                Some(pattern) => Some(pattern),
                None => {
                    let error_code = Error::InvalidRegularExpression.code();
                    let message = ListTransactionsResponse { error_code, ..Default::default() };
                    return State::Ready(answer(&request, &message));
                }
            },
        };
        let mut producers = r.producer_id_filters.clone();
        producers.sort_unstable();
        let states = STATES.into_iter().filter(|s| r.state_filters.contains(s)).collect();
        self.events.push(Event::Ask(from, Ask::Look(Look::Names("".into()))));
        let permit = self.permit(peer);
        State::Names(Box::new(Names { permit, request, pattern, producers, states, found: Vec::new() }))
    }

    /// The core has told some more names.
    pub(super) fn named(&mut self, to: Address, mut all: Box<Names>, list: Vec<Shown>, now: i64) -> State {
        self.spent += list.len() / 8;
        let next = list.last().filter(|_| list.len() == MOST).map(|s| s.name.clone());
        let mut found = std::mem::take(&mut all.found);
        found.extend(list.into_iter().filter(|s| all.wants(s, now)));
        all.found = found;
        if let Some(name) = next {
            self.events.push(Event::Ask(to, Ask::Look(Look::Names((&*name).into()))));
            return State::Names(all);
        }
        if all.pattern.is_none() {
            let heavy = all.found.len() > HEAVY * self.piece;
            return self.write(to, heavy, move || all.listed());
        }
        self.write(to, true, move || all.matched(0))
    }

    pub(super) fn describe_producers(&mut self, from: Address, peer: &Arc<Peer>, request: Request) -> State {
        let Body::DescribeProducers(r) = request.body() else { unreachable!() };
        let permit = self.permit(peer);
        let (pass, mut slots, mut results) = (permit.pass(), Map::with_hasher(self.settings.hashes()), Vec::new());
        for t in &r.topics {
            let topic = pass.check(Action::Read, t.name, self.topics.find(t.name, Uuid::ZERO));
            for p in &t.partition_indexes {
                let slot = topic.as_ref().map_err(|e| *e);
                let slot = slot.and_then(|t| t.slot(*p).ok_or(Error::UnknownTopicOrPartition));
                results.push(slot.and_then(|slot| {
                    let n = slots.len() as u32;
                    match slots.entry(slot) {
                        Entry::Vacant(e) => Ok(*e.insert(n)),
                        // Otherwise a small question could have an answer without end.
                        Entry::Occupied(_) => Err(Error::InvalidRequest),
                    }
                }));
            }
        }
        let mut all = Box::new(Writers { request, results, slots: Arc::default(), found: Vec::new() });
        if slots.is_empty() {
            return self.write(from, all.results.len() > HEAVY * self.piece, move || all.told());
        }
        all.slots = Arc::new(slots);
        self.events.push(Event::Ask(from, Ask::Look(Look::Writers(all.slots.clone(), usize::MAX))));
        State::Writers(all)
    }

    /// The core has told some more producers, and has so many left to look at.
    pub(super) fn wrote(
        &mut self,
        to: Address,
        mut all: Box<Writers>,
        mut list: Vec<(u32, Writer)>,
        left: usize,
    ) -> State {
        self.spent += list.len() / 8;
        all.found.append(&mut list);
        if left > 0 {
            self.events.push(Event::Ask(to, Ask::Look(Look::Writers(all.slots.clone(), left))));
            return State::Writers(all);
        }
        self.write(to, all.results.len() + all.found.len() > HEAVY * self.piece, move || all.told())
    }

    /// A helper has done a part of its work, and others were waiting. This goes to the end of the line.
    pub(super) fn again(&mut self, to: Address, answer: Answer) -> State {
        self.slow.push(Slow::Write(Reply { to, answer }));
        State::Whole
    }
}

impl Names {
    fn wants(&self, s: &Shown, now: i64) -> bool {
        let Body::ListTransactions(r) = self.request.body() else { unreachable!() };
        (r.producer_id_filters.is_empty() || self.producers.binary_search(&s.id.0).is_ok())
            // Whoever asks only for states that do not exist gets nothing.
            && (r.state_filters.is_empty() || self.states.contains(&s.state))
            && (r.duration_filter < 0 || now - s.began > r.duration_filter)
    }

    /// Takes out what the pattern does not stand for, bit by bit: `next` is the first name that was not compared yet.
    fn matched(mut self: Box<Self>, next: usize) -> Answer {
        let Some(pattern) = &self.pattern else { return self.listed() };
        let (mut left, mut i) = (TURN, next);
        while let Some(s) = self.found.get_mut(i).filter(|_| left > 0) {
            left = left.saturating_sub(16 + s.name.len());
            if !pattern.is_match(&s.name) {
                // Without a state it goes in the end, all of them together.
                s.state = "";
            }
            i += 1;
        }
        if i < self.found.len() {
            return Answer::Outside(Box::new(move |_| Ok(self.matched(i))));
        }
        self.found.retain(|s| !s.state.is_empty());
        self.listed()
    }

    fn listed(&self) -> Answer {
        use list_transactions_response::TransactionState;
        let Body::ListTransactions(r) = self.request.body() else { unreachable!() };
        let pass = self.permit.pass();
        let may_see = |s: &&Shown| pass.may(Action::Describe, Kind::Transaction, &s.name);
        let states = self.found.iter().filter(may_see).map(|s| TransactionState {
            transactional_id: &s.name,
            producer_id: s.id.0,
            transaction_state: s.state,
        });
        let unknown = r.state_filters.iter().filter(|s| !STATES.contains(s)).copied();
        let (unknown_state_filters, transaction_states) = (unknown.collect(), states.collect());
        let message = ListTransactionsResponse { unknown_state_filters, transaction_states, ..Default::default() };
        answer(&self.request, &message)
    }
}

impl Described {
    fn told(self: Box<Self>) -> Answer {
        use describe_transactions_response::*;
        let Body::DescribeTransactions(r) = self.request.body() else { unreachable!() };
        let pass = self.permit.pass();
        let states = r.transactional_ids.iter().zip(&self.results).map(|(&transactional_id, result)| {
            let told = result.map(|n| &self.found[n]);
            let (now, parts) = match told.map(|told| (&told.now, &told.parts)) {
                Ok((Some(now), parts)) => (now, parts),
                other => {
                    let error_code = other.err().unwrap_or(Error::TransactionNotFound).code();
                    return TransactionState { error_code, transactional_id, ..Default::default() };
                }
            };
            let (mut topics, mut places) = (Vec::<TopicData<'_>>::new(), BTreeMap::new());
            for (name, numbers) in parts {
                let place = *places.entry(&**name).or_insert_with(|| {
                    pass.topic(Action::Describe, name).ok()?;
                    topics.push(TopicData { topic: name, partitions: Vec::new() });
                    Some(topics.len() - 1)
                });
                if let Some(place) = place {
                    topics[place].partitions.extend(numbers);
                }
            }
            TransactionState {
                error_code: 0,
                transactional_id,
                transaction_state: now.0.state,
                transaction_timeout_ms: now.1,
                transaction_start_time_ms: now.0.began,
                producer_id: now.0.id.0,
                producer_epoch: now.0.id.1,
                topics,
            }
        });
        let message = DescribeTransactionsResponse { transaction_states: states.collect(), ..Default::default() };
        answer(&self.request, &message)
    }
}

impl Writers {
    fn told(mut self: Box<Self>) -> Answer {
        use describe_producers_response::*;
        let Body::DescribeProducers(r) = self.request.body() else { unreachable!() };
        // One that came twice moved while the core looked through all of them. The last time counts.
        self.found.reverse();
        self.found.sort_by_key(|(n, w)| (*n, w.id));
        self.found.dedup_by_key(|(n, w)| (*n, w.id));
        let (mut results, mut found) = (self.results.iter(), self.found.iter().peekable());
        let topics = r.topics.iter().map(|t| {
            let partitions = t.partition_indexes.iter().zip(&mut results).map(|(p, result)| {
                let producers =
                    std::iter::from_fn(|| found.next_if(|f| Ok(f.0) == *result)).map(|(_, w)| ProducerState {
                        producer_id: w.id,
                        producer_epoch: w.epoch as i32,
                        last_sequence: w.sequence,
                        last_timestamp: w.time,
                        coordinator_epoch: if w.decided { 0 } else { -1 },
                        current_txn_start_offset: w.first.unwrap_or(-1),
                    });
                let error = result.err().unwrap_or(Error::None);
                PartitionResponse {
                    partition_index: *p,
                    error_code: error.code(),
                    error_message: error.message(),
                    active_producers: producers.collect(),
                }
            });
            TopicResponse { name: t.name, partitions: partitions.collect() }
        });
        let topics = topics.collect();
        answer(&self.request, &DescribeProducersResponse { topics, ..Default::default() })
    }
}
