//! Requests that have to do with records: which partitions they mean, and their answers.
use super::{Front, HEAVY, Parts, State};
use crate::{
    archive::{Archive, unless_gone},
    core::{
        Address, Answer, Append, Ask, Event, Found, Peer, Reply, Rest, Stored,
        access::{Action, Kind},
        pass::Pass,
    },
    front::Slow,
    protocol::{
        batch::{self, Batch},
        error::Error,
        messages::*,
        request::{Body, Request, respond},
        wire::Uuid,
    },
    slice::Slice,
};
use std::{io, sync::Arc};

impl Front {
    // ---- Produce.

    /// Whether a helper has to look for the keys: the client may write to a compacted topic, and its records are many or compressed. The helper itself
    /// never asks, and a copy of another server keeps what the source has.
    pub(super) fn has_long_keys(&mut self, peer: &Peer, request: &Request) -> bool {
        self.share > 0 && self.settings.follower.is_none() && {
            let pass = Pass::new(peer, self.settings.guarded().then_some(&*self.rules), self.settings.open);
            request.has_long_keys(|name, id| {
                pass.check(Action::Write, name, self.topics.find(name, id)).is_ok_and(|t| t.limits.compact)
            })
        }
    }

    /// Begins with the batches of a request, as far as there is time and the core has not too many of them already.
    pub(super) fn produce(&mut self, to: Address, peer: &Peer, state: &mut State) {
        let State::Produce(parts) = state else { return };
        let Parts { request, results, left, bare: refused, message_limit } = parts;
        let mut room = batch::NAMED - refused.iter().map(|b| b.1.len()).sum::<usize>();
        let mut untaken = request.untaken();
        let request_version = request.version;
        let (Body::Produce(r), mut batches) = request.batches() else { unreachable!() };
        let (now, largest) = (self.now.wall, self.settings.batch());
        let follower = self.settings.follower.as_deref();
        let placed = follower.is_some() && r.transactional_id == follower;
        let pass = Pass::new(peer, self.settings.guarded().then_some(&*self.rules), self.settings.open);
        // The first batch of a transaction asks for it.
        let (mut name, adds) = (None, request_version >= 12);
        let may_commit = || r.transactional_id.filter(|id| pass.may(Action::Write, Kind::Transaction, id));
        let mut begun = results.len();
        'all: for t in &r.topic_data {
            if begun >= t.partition_data.len() {
                begun -= t.partition_data.len();
                continue;
            }
            let topic = pass.check(Action::Write, t.name, self.topics.find(t.name, t.topic_id));
            for p in &t.partition_data[std::mem::take(&mut begun)..] {
                if self.spent >= self.share || *left - untaken >= self.piece {
                    break 'all;
                }
                let Some(batch) = batches.next() else { break 'all };
                untaken -= 1;
                let mut place = |b: &Batch, bytes: &[u8], bare: Option<Vec<i32>>| {
                    let topic = topic.as_ref().map_err(|e| *e)?;
                    let slot = topic.slot(p.index).ok_or(Error::UnknownTopicOrPartition)?;
                    let limits = &topic.limits;
                    if b.len as usize > largest || !placed && b.len > limits.message.unwrap_or(*message_limit) {
                        return Err(Error::MessageTooLarge);
                    }
                    if placed {
                        return Ok((slot, false, limits.lag()));
                    }
                    if b.records != b.count {
                        return Err(Error::InvalidRecord);
                    }
                    if b.in_transaction() && name.is_none() {
                        name = Some(Arc::from(may_commit().ok_or(Error::TransactionNotAllowed)?));
                    }
                    let early = b.first_time < now.saturating_sub(limits.early);
                    if !limits.stamp && (early || b.max_time > now.saturating_add(limits.late)) {
                        return Err(Error::InvalidTimestamp);
                    }
                    if limits.compact {
                        let mut bare = bare.map_or_else(|| batch::bare(bytes, room), Ok)?;
                        if !bare.is_empty() {
                            bare.truncate(room);
                            room -= bare.len();
                            refused.push((results.len() as u32, bare));
                            return Err(Error::InvalidRecord);
                        }
                    }
                    Ok((slot, limits.stamp, limits.lag()))
                };
                // Looking for the keys takes longer than the checksum.
                let bytes_per_step = if topic.as_ref().is_ok_and(|t| t.limits.compact) { 64 } else { 2048 };
                self.spent += 2 + batch.as_ref().map_or(0, |b| b.1.len() / bytes_per_step);
                let result = match batch {
                    // Who may not write here learns nothing else.
                    _ if matches!(topic, Err(Error::TopicNotAllowed)) => Err(Error::TopicNotAllowed),
                    _ if !(-1..=1).contains(&r.acks) => Err(Error::InvalidRequiredAcks),
                    // Clients take it as "not yet" and go on asking.
                    _ if follower.is_some() && !placed => Err(Error::NotLeaderOrFollower),
                    Err(e) => Err(e),
                    Ok((batch, bytes, bare)) => place(&batch, &bytes, bare).map(|(slot, stamp, lag)| {
                        let to = Address { piece: results.len() as u32, ..to };
                        let name = name.clone().filter(|_| batch.in_transaction());
                        Append { to, slot, stamp, lag, placed, name, adds, batch, bytes }
                    }),
                };
                *left -= result.is_err() as usize;
                results.push(Err(result.as_ref().err().copied().unwrap_or(Error::Unknown)));
                self.events.extend(result.map(Event::Append));
            }
        }
        self.produced(to, state);
    }

    /// The answer can be given when every batch has a result.
    pub(super) fn produced(&mut self, to: Address, state: &mut State) {
        if let State::Produce(Parts { left: 0, .. }) = state
            && let State::Produce(p) = std::mem::replace(state, State::Whole)
        {
            let many = p.results.len() + p.bare.iter().map(|b| b.1.len()).sum::<usize>();
            *state = self.write(to, many > HEAVY * self.piece, move || p.stored());
        }
    }

    // ---- Requests that ask one thing about each partition.

    /// Finds the slots, and asks the core in pieces. Each partition is one entry: its number, and what the request says about it.
    fn ask_each<'a, T>(
        &mut self,
        from: Address,
        peer: &Peer,
        action: Action,
        topics: impl Iterator<Item = (&'a str, Vec<(i32, i64)>)>,
        only_if: fn(&crate::core::configs::Limits) -> Result<(), Error>,
        kind: fn(Vec<(u32, u64, i64)>) -> Ask,
    ) -> (Vec<Result<T, Error>>, usize) {
        let (mut results, mut asked) = (Vec::new(), Vec::new());
        let pass = Pass::new(peer, self.settings.guarded().then_some(&*self.rules), self.settings.open);
        for (name, partitions) in topics {
            let topic = pass
                .check(action, name, self.topics.find(name, Uuid::ZERO))
                .and_then(|t| only_if(&t.limits).map(|_| t));
            for (partition, value) in partitions {
                let slot = topic
                    .as_ref()
                    .map_err(|e| *e)
                    .and_then(|t| t.slot(partition).ok_or(Error::UnknownTopicOrPartition));
                asked.extend(slot.map(|slot| (results.len() as u32, slot, value)));
                results.push(Err(slot.err().unwrap_or(Error::Unknown)));
            }
        }
        for part in asked.chunks(self.piece) {
            self.events.push(Event::Ask(from, kind(part.to_vec())));
        }
        (results, asked.len())
    }

    pub(super) fn list_offsets(&mut self, from: Address, peer: &Peer, request: Request) -> State {
        let Body::ListOffsets(r) = request.body() else { unreachable!() };
        let topics =
            r.topics.iter().map(|t| (t.name, t.partitions.iter().map(|p| (p.partition_index, p.timestamp)).collect()));
        let find = if r.isolation_level == 1 { |all| Ask::Find(all, true) } else { |all| Ask::Find(all, false) };
        let (results, left) = self.ask_each(from, peer, Action::Describe, topics, |_| Ok(()), find);
        let parts = Parts { request, results, left, bare: Vec::new(), message_limit: 0 };
        if left == 0 { self.found(from, parts) } else { State::List(parts) }
    }

    /// The offsets are there, but older records may hold better ones.
    pub(super) fn found(&mut self, from: Address, mut parts: Parts<Found>) -> State {
        if !parts.results.iter().flatten().any(|f| f.rest.is_some()) {
            return self.write(from, parts.results.len() > HEAVY * self.piece, move || parts.listed());
        }
        let search = move |archive: &Archive| {
            parts.results.iter_mut().flatten().try_for_each(|f| search(f, archive))?;
            Ok(parts.listed())
        };
        self.slow.push(Slow::Read(Reply { to: from, answer: Answer::Outside(Box::new(search)) }));
        State::Whole
    }

    pub(super) fn delete_records(&mut self, from: Address, peer: &Peer, request: Request) -> State {
        let Body::DeleteRecords(r) = request.body() else { unreachable!() };
        let topics =
            r.topics.iter().map(|t| (t.name, t.partitions.iter().map(|p| (p.partition_index, p.offset)).collect()));
        // Of a topic that keeps the last record of each key, nothing can be cut off.
        let only_if = |limits: &crate::core::configs::Limits| limits.delete.then_some(()).ok_or(Error::PolicyViolation);
        let (results, left) = self.ask_each(from, peer, Action::Delete, topics, only_if, Ask::Cut);
        let parts = Parts { request, results, left, bare: Vec::new(), message_limit: 0 };
        if left == 0 { State::Ready(parts.cut()) } else { State::Cut(parts) }
    }
}

/// Looks for a better offset in records that are not in memory any more.
fn search(f: &mut Found, archive: &Archive) -> io::Result<()> {
    let Some(Rest { slot, start, time, near, older }) = f.rest.take() else { return Ok(()) };
    if !near.is_empty() {
        let all = near.iter().map(Slice::read).collect::<io::Result<Vec<_>>>()?;
        f.at = batch::search(&all, start, time);
    }
    if !older {
        return Ok(());
    }
    let found = if time == -3 {
        // Of two that are equally new, the one that comes first counts.
        unless_gone(archive.find_latest(slot, start))?.filter(|l| f.at.is_none_or(|at| at.1 <= l.1))
    } else {
        unless_gone(archive.find_time(slot, start, time))?
    };
    f.at = found.or(f.at);
    Ok(())
}

impl Parts<Stored> {
    pub(super) fn stored(&self) -> Answer {
        use produce_response::*;
        let Body::Produce(r) = self.request.body() else { unreachable!() };
        if r.acks == 0 {
            // Closing is the only way to tell a producer that listens to nothing.
            return if self.results.iter().any(Result::is_err) { Answer::Close } else { Answer::Nothing };
        }
        // A producer that is out of time can go on with this one, and hears then whether somebody else has its name.
        let known = |e: Error| match (e, self.request.version) {
            (Error::ProducerFenced, _) => Error::InvalidProducerEpoch,
            (Error::InvalidTxnState, 11..) => Error::TransactionAbortable,
            (Error::ConcurrentTransactions, ..12) => Error::NotEnoughReplicas,
            _ => e,
        };
        let mut results = (0..).zip(&self.results);
        let mut bare = self.bare.iter().peekable();
        let mut one = |(p, (n, result)): (
            &produce_request::PartitionProduceData<'_>,
            (u32, &Result<Stored, Error>),
        )| match result {
            Ok(s) => PartitionProduceResponse {
                index: p.index,
                base_offset: s.base,
                log_append_time_ms: s.time,
                log_start_offset: s.start,
                ..Default::default()
            },
            Err(e) => PartitionProduceResponse {
                index: p.index,
                error_code: known(*e).code(),
                base_offset: -1,
                error_message: known(*e).message(),
                record_errors: bare.next_if(|b| b.0 == n).map_or(Vec::new(), |b| {
                    b.1.iter().map(|n| BatchIndexAndErrorMessage { batch_index: *n, ..Default::default() }).collect()
                }),
                ..Default::default()
            },
        };
        let topics = r.topic_data.iter().map(|t| TopicProduceResponse {
            name: t.name,
            topic_id: t.topic_id,
            partition_responses: t.partition_data.iter().zip(&mut results).map(&mut one).collect(),
        });
        let message = ProduceResponse { responses: topics.collect(), ..Default::default() };
        Answer::Bytes(respond(&message, self.request.version, self.request.correlation).buf)
    }
}

impl Parts<Found> {
    fn listed(&self) -> Answer {
        use list_offsets_response::*;
        let Body::ListOffsets(r) = self.request.body() else { unreachable!() };
        let mut results = self.results.iter();
        let one = |(p, result): (&list_offsets_request::ListOffsetsPartition, &Result<Found, Error>)| {
            let found = result.as_ref().ok().and_then(|f| f.at.filter(|at| at.0 < f.end));
            let (offset, timestamp) = found.unwrap_or((-1, -1));
            ListOffsetsPartitionResponse {
                partition_index: p.partition_index,
                error_code: result.as_ref().err().map_or(0, |e| e.code()),
                offset,
                timestamp,
                leader_epoch: if found.is_some() { 0 } else { -1 },
            }
        };
        let topics = r.topics.iter().map(|t| ListOffsetsTopicResponse {
            name: t.name,
            partitions: t.partitions.iter().zip(&mut results).map(one).collect(),
        });
        let message = ListOffsetsResponse { topics: topics.collect(), ..Default::default() };
        Answer::Bytes(respond(&message, self.request.version, self.request.correlation).buf)
    }
}

impl Parts<i64> {
    pub(super) fn cut(&self) -> Answer {
        use delete_records_response::*;
        let Body::DeleteRecords(r) = self.request.body() else { unreachable!() };
        let mut results = self.results.iter();
        let topics = r.topics.iter().map(|t| DeleteRecordsTopicResult {
            name: t.name,
            partitions: (t.partitions.iter().zip(&mut results))
                .map(|(p, result)| DeleteRecordsPartitionResult {
                    partition_index: p.partition_index,
                    low_watermark: *result.as_ref().unwrap_or(&-1),
                    error_code: result.as_ref().err().map_or(0, |e| e.code()),
                })
                .collect(),
        });
        let message = DeleteRecordsResponse { topics: topics.collect(), ..Default::default() };
        Answer::Bytes(respond(&message, self.request.version, self.request.correlation).buf)
    }
}
