//! Producers with a name: how they begin, what they add to a transaction, and what happens to its batches when it is decided. The rules
//! are in `transactions`, and what readers see of a partition is in `stable`.
use super::{
    Call, Core, Out, Timer,
    access::{Action, Kind},
    answer,
    change::Change,
    stable::Runs,
    transactions::{Begin, Id, NOBODY, Next, Open, Place},
};
use crate::protocol::{
    batch::Batch,
    error::Error,
    messages::*,
    wire::{Uuid, Writer},
};

/// The longest time in milliseconds that a transaction may ask for, as with Kafka: 15 minutes.
const LONGEST: i32 = 15 * 60_000;
/// From this version on, a client that decides a transaction gets a new epoch with the answer.
const RAISES: i16 = 5;

/// Clients that do not know the newer error, which came with version `since`, get the older one.
fn known(e: Error, version: i16, since: i16) -> Error {
    if e == Error::ProducerFenced && version < since { Error::InvalidProducerEpoch } else { e }
}

impl Core {
    // ---- What clients ask for.

    /// A producer begins with a name. Whatever is open under it is aborted.
    pub(super) fn begin_named(&mut self, call: &Call, r: &InitProducerIdRequest<'_>, name: &str, out: &mut Out) {
        let was = (r.producer_id, r.producer_epoch);
        let half = (was.0 == NOBODY.0) != (was.1 == NOBODY.1);
        let result = if !self.pass(call).may(Action::Write, Kind::Transaction, name) {
            Err(Error::TransactionNotAllowed)
        } else if name.is_empty() || half {
            Err(Error::InvalidRequest)
        } else if !(1..=LONGEST).contains(&r.transaction_timeout_ms) {
            Err(Error::InvalidTransactionTimeout)
        } else {
            if let Some(change) = self.transactions.crowded(name) {
                self.change(&change);
            }
            let was = Some(was).filter(|was| *was != NOBODY);
            let b = Begin { name, was, timeout: r.transaction_timeout_ms, ..Begin::default() };
            let fresh = self.producer_id();
            self.transactions.begin(&b, self.now.wall, || fresh)
        };
        let (error, (producer_id, producer_epoch)) = self.follow(result, call.request.version, 4);
        let message =
            InitProducerIdResponse { error_code: error.code(), producer_id, producer_epoch, ..Default::default() };
        // Also an answer that changes nothing tells about something that may not be on the disk yet.
        self.reply_after(self.log.added, call.from, answer(call, &message), out);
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
            self.transactions.add(name, id, places, self.now.steady).map_err(|e| known(e, call.request.version, 2))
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
            .and_then(|_| self.transactions.add(name, id, [Place::Group(r.group_id)], self.now.steady))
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

    // ---- Time.

    /// Makes sure that the core runs when the next transaction is out of time.
    pub(super) fn watch_transactions(&mut self) {
        let Some(at) = self.transactions.deadline() else { return };
        if self.overdue.is_some_and(|timer| timer.0 <= at) {
            return;
        }
        if let Some(timer) = self.overdue.take() {
            self.timers.remove(&timer);
        }
        self.overdue = Some(self.timer(at - self.now.steady, Timer::Overdue));
    }

    /// Aborts a transaction that is out of time, if there is one.
    pub(super) fn abort_overdue(&mut self) {
        self.overdue = None;
        let fresh = self.producer_id();
        if let Some(change) = self.transactions.late(self.now.steady, self.now.wall, || fresh) {
            self.change(&change);
        }
        self.watch_transactions();
    }

    /// Forgets the names that nobody uses any more.
    pub(super) fn forget_names(&mut self) {
        while let Some(change) = self.transactions.unused(self.now.wall) {
            self.change(&change);
        }
    }

    // ---- What takes effect.

    /// Notes a batch of a transaction. Until somebody decides, it counts for nobody who reads only what is committed.
    pub(super) fn note(&mut self, slot: u64, b: &Batch) {
        let id = (b.producer, b.epoch);
        if b.in_transaction()
            && self.transactions.took(id, slot, b.base..b.end(), self.now.steady)
            && let Some(p) = self.parts.get_mut(&slot)
        {
            p.marks.begin(b.base);
        }
    }

    pub(super) fn apply_transaction(&mut self, change: &Change<'_>, entry: u64) {
        match change {
            Change::Aborted { slot, runs } => {
                if let Some(p) = self.part_mut(*slot) {
                    runs.iter().for_each(|run| p.marks.abort(run.0..run.1));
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
                let Some((open, commit)) = self.transactions.apply(change) else { return };
                self.end_positions(&open, commit, entry);
                if entry == 0 {
                    // What a start reads is on the disk.
                    self.settle(&open, commit, &mut Vec::new());
                } else {
                    self.decided.push_back((entry, open, commit));
                }
            }
        }
    }

    /// Everybody may know how a transaction ended. Fetches that have enough with what counts now go to `ready`. Those that wait where something was
    /// aborted go on waiting.
    pub(super) fn settle(&mut self, open: &Open, commit: bool, ready: &mut Vec<u64>) {
        self.spent += open.slots.len() as u64;
        for (slot, runs) in &open.slots {
            let (Some(runs), Some(p)) = (runs, self.parts.get_mut(slot)) else { continue };
            let before = p.stable();
            p.marks.end(runs, commit);
            p.marks.cut(p.start);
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
        let mut aborted = |slot: u64, runs: Vec<(i64, i64)>| {
            if !runs.is_empty() {
                Change::Aborted { slot, runs }.write(w);
            }
        };
        for (&slot, p) in &self.parts {
            aborted(slot, p.marks.aborted(0, i64::MAX).map(|run| (run.start, run.end)).collect());
        }
        let undone = self.decided.iter().filter(|d| !d.2).flat_map(|d| &d.1.slots);
        for (&slot, runs) in undone.filter(|(slot, _)| self.parts.contains_key(slot)) {
            aborted(slot, runs.iter().flat_map(Runs::all).map(|run| (run.start, run.end)).collect());
        }
    }
}
