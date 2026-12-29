//! Producers with a name: how they begin, what they add to a transaction, and what happens to its batches when it is decided. The rules
//! are in `transactions`, and what readers see of a partition is in `stable`.
use super::{
    Call, Core, Now, Out, Space, Timer,
    access::{Action, Kind},
    answer,
    change::Change,
    transactions::{Begin, Id, NOBODY, Next, Open, Place},
};
use crate::protocol::{
    batch::Batch,
    error::Error,
    messages::*,
    wire::{Uuid, Writer},
};

/// From this version on, a client that decides a transaction gets a new epoch with the answer.
const RAISES: i16 = 5;

/// Clients that do not know the newer error, which came with version `since`, get the older one.
fn known(e: Error, version: i16, since: i16) -> Error {
    if e == Error::ProducerFenced && version < since { Error::InvalidProducerEpoch } else { e }
}

impl Core {
    // ---- What clients ask for.

    /// A producer begins with a name. Whatever is open under it is aborted, unless the producer has come back to decide it.
    pub(super) fn begin_named(&mut self, call: &Call, r: &InitProducerIdRequest<'_>, name: &str, out: &mut Out) {
        let was = (r.producer_id, r.producer_epoch);
        let half = (was.0 == NOBODY.0) != (was.1 == NOBODY.1);
        let (policy, two_phase, keep) = (self.group_settings.policy, r.enable2_pc, r.keep_prepared_txn);
        let may = |action| self.pass(call).may(action, Kind::Transaction, name);
        // One that stays open for as long as it takes also holds up all who read only what is committed. So it has to be allowed twice.
        let result = if !may(Action::Write) || two_phase && !(policy.two_phase && may(Action::TwoPhaseCommit)) {
            Err(Error::TransactionNotAllowed)
        } else if name.is_empty() || half {
            Err(Error::InvalidRequest)
        } else if !two_phase && !(1..=policy.transaction).contains(&r.transaction_timeout_ms) {
            Err(Error::InvalidTransactionTimeout)
        } else {
            if let Some(change) = self.transactions.crowded(name) {
                self.change(&change);
            }
            let was = Some(was).filter(|was| *was != NOBODY);
            // Whoever asks for the time that it may be open hears the longest there is, as with Kafka.
            let timeout = if two_phase { i32::MAX } else { r.transaction_timeout_ms };
            let b = Begin { name, was, timeout, two_phase, keep };
            let fresh = self.producer_id();
            self.transactions.begin(&b, self.now.wall, || fresh)
        };
        let (error, (producer_id, producer_epoch)) = self.follow(result, call.request.version, 4);
        // Whoever came back compares this with what it wrote down before it was going to commit.
        let open = self.transactions.show(name).and_then(|s| s.2).filter(|_| keep && error == Error::None);
        let (ongoing_txn_producer_id, ongoing_txn_producer_epoch) = open.map_or(NOBODY, |open| open.id);
        let message = InitProducerIdResponse {
            error_code: error.code(),
            producer_id,
            producer_epoch,
            ongoing_txn_producer_id,
            ongoing_txn_producer_epoch,
            ..Default::default()
        };
        // Also an answer that changes nothing tells about something that may not be on the disk yet.
        self.reply_after(self.log.added, call.from, answer(call, &message), out);
    }

    /// Once two phases are turned off, whatever is open can still be decided, but nobody begins another one.
    pub(super) fn may_begin(&self, producer: i64) -> Result<(), Error> {
        let not = !self.group_settings.policy.two_phase && self.transactions.begins_without_limit(producer);
        if not { Err(Error::TransactionNotAllowed) } else { Ok(()) }
    }

    /// Does what an answer of `transactions` says.
    fn follow(&mut self, result: Result<Next<'_>, Error>, version: i16, since: i16) -> (Error, Id) {
        match result {
            Ok(Next::Same(id)) => (Error::None, id),
            Ok(Next::Change(id, change)) => {
                self.change(&change);
                (Error::None, id)
            }
            Err(e) => (known(e, version, since), NOBODY),
        }
    }

    /// A producer says where it is going to write to. Either all of it is added, or nothing.
    pub(super) fn add_partitions(&mut self, call: &Call, r: &AddPartitionsToTxnRequest<'_>, out: &mut Out) {
        use add_partitions_to_txn_response::*;
        let (name, pass) = (r.v3_and_below_transactional_id, self.pass(call));
        let id = (r.v3_and_below_producer_id, r.v3_and_below_producer_epoch);
        let allowed = pass.may(Action::Write, Kind::Transaction, name);
        let mut slots = Vec::new();
        for t in &r.v3_and_below_topics {
            let topic = pass.check(Action::Write, t.name, self.topics.find(t.name, Uuid::ZERO));
            let slot = |p: &i32| topic.and_then(|t| t.slot(*p).ok_or(Error::UnknownTopicOrPartition));
            slots.extend(t.partitions.iter().map(slot));
        }
        let all = if !allowed {
            Err(Error::TransactionNotAllowed)
        } else if slots.iter().any(Result::is_err) {
            Err(Error::NotAttempted)
        } else {
            let places = slots.iter().flatten().map(|slot| Place::Slot(*slot));
            let added = self.may_begin(id.0).and_then(|_| self.transactions.add(name, id, places, self.now));
            added.map_err(|e| known(e, call.request.version, 2))
        };
        let mut each = slots.iter().map(|slot| match (slot, all) {
            (Err(e), _) if allowed => *e,
            (_, Err(e)) => e,
            _ => Error::None,
        });
        let topics = r.v3_and_below_topics.iter().map(|t| AddPartitionsToTxnTopicResult {
            name: t.name,
            results_by_partition: (t.partitions.iter().zip(&mut each))
                .map(|(p, e)| AddPartitionsToTxnPartitionResult { partition_index: *p, partition_error_code: e.code() })
                .collect(),
        });
        let message =
            AddPartitionsToTxnResponse { results_by_topic_v3_and_below: topics.collect(), ..Default::default() };
        // Nothing is written down, see `transactions`. But the name can have lost its producer a moment ago, or the topic can be gone.
        let after = if all.is_ok() { 0 } else { self.log.added };
        self.reply_after(after, call.from, answer(call, &message), out);
    }

    /// A producer says for which group it is going to store positions.
    pub(super) fn add_group(&mut self, call: &Call, r: &AddOffsetsToTxnRequest<'_>, out: &mut Out) {
        let (name, id) = (r.transactional_id, (r.producer_id, r.producer_epoch));
        let pass = self.pass(call);
        let result = match pass.may(Action::Write, Kind::Transaction, name) {
            true => pass.group(Action::Read, r.group_id),
            false => Err(Error::TransactionNotAllowed),
        };
        let result = result
            .and_then(|_| self.may_begin(id.0))
            .and_then(|_| self.transactions.add(name, id, [Place::Group(r.group_id)], self.now))
            .map_err(|e| known(e, call.request.version, 2));
        let error_code = result.err().map_or(0, |e| e.code());
        // As with partitions.
        let after = if error_code == 0 { 0 } else { self.log.added };
        let message = AddOffsetsToTxnResponse { error_code, ..Default::default() };
        self.reply_after(after, call.from, answer(call, &message), out);
    }

    /// A producer decides its transaction.
    pub(super) fn end_transaction(&mut self, call: &Call, r: &EndTxnRequest<'_>, out: &mut Out) {
        let (name, id, version) = (r.transactional_id, (r.producer_id, r.producer_epoch), call.request.version);
        let result = if self.pass(call).may(Action::Write, Kind::Transaction, name) {
            let fresh = self.producer_id();
            self.transactions.end(name, id, r.committed, version >= RAISES, self.now.wall, || fresh)
        } else {
            Err(Error::TransactionNotAllowed)
        };
        let (error, (producer_id, producer_epoch)) = self.follow(result, version, 2);
        let message = EndTxnResponse { error_code: error.code(), producer_id, producer_epoch, ..Default::default() };
        self.reply_after(self.log.added, call.from, answer(call, &message), out);
    }

    // ---- What tools ask for.

    /// Somebody wants to free partitions from transactions that stay open. Between Kafka's servers this request also carries every decision, but here
    /// that is one entry in the journal.
    pub(super) fn write_markers(&mut self, call: &Call, r: &WriteTxnMarkersRequest<'_>, out: &mut Out) {
        use write_txn_markers_response::*;
        let pass = self.pass(call);
        let allowed = pass.cluster(Action::Alter).or_else(|_| pass.cluster(Action::ClusterAction));
        let markers = r.markers.iter().map(|m| {
            // Whether a transaction counts is decided by its producer alone.
            let allowed = allowed.and(if m.transaction_result { Err(Error::InvalidRequest) } else { Ok(()) });
            let topics = m.topics.iter().map(|t| {
                let partitions = t.partition_indexes.iter().map(|&partition_index| {
                    let result =
                        allowed.and_then(|_| self.free(t.name, partition_index, (m.producer_id, m.producer_epoch)));
                    let error_code = result.err().map_or(0, |e| e.code());
                    WritableTxnMarkerPartitionResult { partition_index, error_code }
                });
                WritableTxnMarkerTopicResult { name: t.name, partitions: partitions.collect() }
            });
            WritableTxnMarkerResult { producer_id: m.producer_id, topics: topics.collect() }
        });
        let message = WriteTxnMarkersResponse { markers: markers.collect() };
        self.reply_after(self.log.added, call.from, answer(call, &message), out);
    }

    /// Aborts the transaction that a producer has open in a partition, if there is one. That is always all of it, never one partition alone.
    fn free(&mut self, topic: &str, partition: i32, id: Id) -> Result<(), Error> {
        let slot = self.topics.find(topic, Uuid::ZERO)?.slot(partition).ok_or(Error::UnknownTopicOrPartition)?;
        let fresh = self.producer_id();
        match self.transactions.abort(id, slot, self.now.wall, || fresh)? {
            Some(change) => self.change(&change),
            None if self.producers.epoch(slot, id.0).is_some_and(|now| id.1 < now) => {
                return Err(Error::InvalidProducerEpoch);
            }
            None => {}
        }
        Ok(())
    }

    // ---- Time.

    /// Makes sure that the core runs when the next transaction is out of time, or when names are to be forgotten.
    pub(super) fn watch_transactions(&mut self) {
        let life = self.group_settings.policy.name_life;
        // Many of them go together, so they may stay a little longer.
        let more = (life / 10).min(self.settings.check).max(1);
        // While the disk has no space for that, it can wait.
        let old = self.transactions.idle_since().filter(|_| self.space != Space::Nothing);
        let old = old.map(|at| at + life + more - self.now.wall + self.now.steady);
        let Some(at) = self.transactions.deadline().into_iter().chain(old).min() else { return };
        if self.overdue.is_some_and(|timer| timer.0 <= at) {
            return;
        }
        if let Some(timer) = self.overdue.take() {
            self.timers.remove(&timer);
        }
        self.overdue = Some(self.timer((at - self.now.steady).max(0), Timer::Overdue));
    }

    /// Aborts a transaction that is out of time, if there is one, and forgets some of the names that nobody uses any more.
    pub(super) fn abort_overdue(&mut self) {
        self.overdue = None;
        let fresh = self.producer_id();
        if let Some(change) = self.transactions.late(self.now.steady, self.now.wall, || fresh) {
            self.change(&change);
        }
        let since = self.now.wall - self.group_settings.policy.name_life;
        if self.space != Space::Nothing
            && let Some(change) = self.transactions.unused(since)
        {
            self.change(&change);
        }
        self.watch_transactions();
    }

    // ---- What takes effect.

    /// Notes a batch of a transaction that came at this time. Until somebody decides, it counts for nobody who reads only what is committed.
    pub(super) fn note(&mut self, slot: u64, b: &Batch, wall: i64) {
        let id = (b.producer, b.epoch);
        if b.in_transaction()
            && self.transactions.took(id, slot, b.base..b.end(), Now { wall, ..self.now })
            && let Some(p) = self.parts.get_mut(&slot)
        {
            p.marks.begin(b.base);
        }
    }

    pub(super) fn apply_transaction(&mut self, change: &Change<'_>, entry: u64) {
        match change {
            Change::Aborted { slot, all } => {
                if let Some(p) = self.part_mut(*slot) {
                    all.iter().for_each(|(producer, first, end)| p.marks.abort(*producer, *first..*end));
                }
            }
            Change::Opened { slots, .. } => {
                self.transactions.apply(change);
                for s in slots {
                    // The topic can have been deleted since then.
                    if let Some(p) = self.part_mut(s.0) {
                        p.marks.begin(s.1);
                    }
                }
            }
            _ => {
                let Some((mut open, commit)) = self.transactions.apply(change) else { return };
                self.end_positions(&open, commit, entry);
                if entry == 0 {
                    // What a start reads is on the disk.
                    self.settle(&mut open, commit, u64::MAX, &mut Vec::new());
                } else {
                    self.decided.push_back((entry, open, commit));
                }
            }
        }
    }

    /// Whether somebody waits for `show_decided`.
    pub(super) fn has_decided(&self) -> bool {
        self.decided.front().is_some_and(|d| d.0 <= self.log.durable)
    }

    /// Goes on with the decisions that are on the disk. One of them can be about very many partitions, so this takes only some at a time. Which
    /// partition comes first makes no difference: whoever commits hears that it counts, and not that everybody has seen it.
    pub(super) fn show_decided(&mut self, ready: &mut Vec<u64>) {
        let until = self.spent + self.settings.slice.div_ceil(4);
        while self.spent < until
            && let Some((entry, mut open, commit)) = self.decided.pop_front_if(|d| d.0 <= self.log.durable)
        {
            self.settle(&mut open, commit, until, ready);
            if !open.slots.is_empty() {
                self.decided.push_front((entry, open, commit));
            }
        }
    }

    /// Everybody may know how a transaction ended, in as many partitions as there is time for. They go from the list. Fetches that have enough with
    /// what counts now go to `ready`. Those that wait where something was aborted go on waiting.
    fn settle(&mut self, open: &mut Open, commit: bool, until: u64, ready: &mut Vec<u64>) {
        while self.spent < until
            && let Some((slot, offsets)) = open.slots.pop_first()
        {
            self.spent += 1;
            let (Some(offsets), Some(p)) = (offsets, self.parts.get_mut(&slot)) else { continue };
            let before = p.stable();
            p.marks.end(open.id.0, &offsets, commit, p.start);
            let after = p.stable();
            if after == before || p.waiting.is_empty() {
                continue;
            }
            let more = p.counting(before..after);
            for id in &p.waiting {
                if let Some(w) = self.waits.get_mut(id).filter(|w| w.committed)
                    && w.more(more)
                {
                    ready.push(*id);
                }
            }
        }
    }

    /// What a start needs to know about transactions. Those that are decided count as such, although their entry may still be on its way: it comes
    /// before the end of the snapshot.
    pub(super) fn write_transactions(&self, w: &mut Writer) {
        self.transactions.write(w, self.now.wall);
        for (&slot, p) in &self.parts {
            if let Some(files) = p.marks.files() {
                let all = files.look().all().map(|(producer, o)| (producer, o.start, o.end)).collect();
                Change::Aborted { slot, all }.write(w);
            }
        }
        for (_, open, _) in self.decided.iter().filter(|d| !d.2) {
            for (&slot, offsets) in open.slots.iter().filter(|(slot, _)| self.parts.contains_key(slot)) {
                let all: Vec<_> = offsets.iter().map(|o| (open.id.0, o.start, o.end)).collect();
                if !all.is_empty() {
                    Change::Aborted { slot, all }.write(w);
                }
            }
        }
    }
}
