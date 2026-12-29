//! Two-phase commit (KIP-939): a program writes to its own database and to a topic, and in the end both have the same.
//!
//! The database decides. Together with its rows it stores which transaction belongs to them, and only then the program commits here. Whatever ends
//! in between, the program or the server, the next program compares what is open here with what the database says.
use crate::{
    tools,
    transactions::{PARTS, RECORDS, TOPIC, ask, batches, build, fetch, produce, read},
    world::{GUEST, World},
};
use std::collections::{BTreeMap, BTreeSet};
use velocior::{
    core::{
        access::{Action, Kind},
        configs::OF_TOPIC,
    },
    protocol::messages::*,
};

const NAME: &str = "transfers";
const HOUR: i64 = 3_600_000;
const SETTING: &str = "transaction.two.phase.commit.enable";
type Id = (i64, i16);
const NOBODY: Id = (-1, -1);

/// What a program hears when it begins: its own id, and that of the transaction that is open.
fn began(bytes: &[u8]) -> Result<(Id, Id), i16> {
    let r: InitProducerIdResponse = read(bytes, 6);
    let open = (r.ongoing_txn_producer_id, r.ongoing_txn_producer_epoch);
    if r.error_code == 0 { Ok(((r.producer_id, r.producer_epoch), open)) } else { Err(r.error_code) }
}

fn init(two_phase: bool, keep: bool) -> InitProducerIdRequest<'static> {
    InitProducerIdRequest {
        transactional_id: Some(NAME),
        transaction_timeout_ms: 60_000,
        enable2_pc: two_phase,
        keep_prepared_txn: keep,
        ..Default::default()
    }
}

fn end(id: Id, committed: bool) -> EndTxnRequest<'static> {
    EndTxnRequest { transactional_id: NAME, producer_id: id.0, producer_epoch: id.1, committed }
}

#[derive(Default)]
struct Story {
    /// The database: the transfers that count with their batches, and the transaction that belongs to the last one.
    rows: BTreeMap<u64, BTreeSet<(i32, u64)>>,
    belongs: Option<Id>,
    transfers: u64,
    batches: u64,
    /// So many transactions were found open and committed, and aborted.
    found: [u64; 2],
    waited: u64,
}

impl Story {
    /// One run of the program. `None` if it ended before its time, or the server did.
    fn run(&mut self, w: &mut World) -> Option<()> {
        // What the last run has sent can still arrive before this one begins, and after it.
        let (mut id, open) = began(&ask(w, &init(true, true), 6)?).unwrap();
        if open != NOBODY {
            let commit = self.belongs == Some(open);
            id = self.decide(w, id, commit)?;
            self.found[!commit as usize] += 1;
        }
        let mut next = [0; PARTS as usize];
        for _ in 0..w.random.below(6) {
            self.transfers += 1;
            let mut sent = BTreeSet::new();
            for _ in 0..1 + w.random.below(4) {
                let part = w.random.below(PARTS as u64) as i32;
                self.batches += 1;
                let sequence = &mut next[part as usize];
                let bytes = build(w, (self.transfers, self.batches), Some((id, *sequence)));
                *sequence += RECORDS;
                let r = produce(Some(NAME), part, &bytes);
                if w.random.below(25) == 0 {
                    w.send(&r, 12);
                    return None;
                }
                let bytes = ask(w, &r, 12)?;
                assert_eq!(read::<ProduceResponse<'_>>(&bytes, 12).responses[0].partition_responses[0].error_code, 0);
                sent.insert((part, self.batches));
            }
            // All of it is stored, so the transaction is prepared. Now the database decides.
            let commit = w.random.below(4) > 0;
            if commit {
                self.rows.insert(self.transfers, sent);
                self.belongs = Some(id);
            }
            match w.random.below(12) {
                0 => return None,
                1 => {
                    w.send(&end(id, commit), 5);
                    return None;
                }
                2 => {
                    // The database can take its time.
                    w.pass(30 * HOUR);
                    self.waited += 1;
                }
                _ => {}
            }
            // Every end brings another epoch, in which each partition counts from the beginning.
            (id, next) = (self.decide(w, id, commit)?, [0; PARTS as usize]);
        }
        Some(())
    }

    /// The server is asked again until it answers, by the same program.
    fn decide(&mut self, w: &mut World, id: Id, commit: bool) -> Option<Id> {
        let bytes = ask(w, &end(id, commit), 5)?;
        let r: EndTxnResponse = read(&bytes, 5);
        assert_eq!(r.error_code, 0, "{id:?} cannot decide");
        Some((r.producer_id, r.producer_epoch))
    }

    /// Nobody ever reads something that the database does not have. `all`: and in the end everything is there.
    fn compare(&self, w: &mut World, all: bool) -> Option<()> {
        let mut seen: BTreeMap<u64, BTreeSet<(i32, u64)>> = BTreeMap::new();
        for part in 0..PARTS {
            let mut at = 0;
            loop {
                let (more, next, stable, _) = batches(&ask(w, &fetch(part, at, true, 1 << 20, 0), 11)?, at);
                for (_, (transfer, number)) in more.into_iter().filter(|(_, mark)| mark.0 > 0) {
                    assert!(seen.entry(transfer).or_default().insert((part, number)), "batch {number} is there twice");
                }
                if next == at || next >= stable {
                    break;
                }
                at = next;
            }
        }
        for (transfer, batches) in &seen {
            let row = self.rows.get(transfer).unwrap_or_else(|| panic!("the database has no transfer {transfer}"));
            // The partitions are read one after the other, and the end of a transaction can arrive in between. In the last look all of it is there.
            assert!(
                if all { row == batches } else { row.is_superset(batches) },
                "transfer {transfer}: {row:?}, {batches:?}"
            );
        }
        assert!(!all || seen.keys().eq(self.rows.keys()), "{} of {} transfers", seen.len(), self.rows.len());
        Some(())
    }
}

/// The records of the topic stay for ever.
fn without_limit(w: &mut World) {
    use incremental_alter_configs_request::*;
    let configs = vec![AlterableConfig { name: "retention.ms", config_operation: 0, value: Some("-1") }];
    let resources = vec![AlterConfigsResource { resource_type: OF_TOPIC, resource_name: TOPIC, configs }];
    let bytes = w.ask(&IncrementalAlterConfigsRequest { resources, ..Default::default() }, 1);
    assert_eq!(read::<IncrementalAlterConfigsResponse<'_>>(&bytes, 1).responses[0].error_code, 0);
}

pub fn run(seed: u64) -> [u64; 6] {
    let mut w = tools::world(seed);
    tools::with_topic(&mut w);
    without_limit(&mut w);
    assert_eq!(tools::set(&mut w, SETTING, Some("true")), 0);
    let mut s = Story::default();
    for _ in 0..5 + w.random.below(25) {
        match w.random.below(6) {
            0 => w.end_soon(),
            1 => w.end(),
            2 => {
                let time = w.random.below(2) as i64 * HOUR;
                w.pass(time);
            }
            _ => {}
        }
        if w.runs() {
            s.run(&mut w);
        }
        if !w.runs() {
            assert!(!w.start(false), "something was lost that was on the disk");
        }
        if w.runs() && w.random.below(4) == 0 {
            s.compare(&mut w, false);
        }
    }
    // The last program finds what is left, and does nothing else.
    w.model.go_on();
    if !w.runs() {
        w.start(true);
    }
    let (id, open) = began(&w.ask(&init(true, true), 6)).unwrap();
    if open != NOBODY {
        s.decide(&mut w, id, s.belongs == Some(open)).unwrap();
    }
    s.compare(&mut w, true).unwrap();
    [w.starts, s.transfers, s.rows.len() as u64, s.found[0], s.found[1], s.waited]
}

/// Nobody holds up the others for as long as they want, unless that was allowed for the server and for the name.
#[test]
fn it_has_to_be_allowed() {
    use create_acls_request::AclCreation;
    let mut w = tools::world(21);
    w.settings.admins = vec!["admin".into()];
    tools::with_topic(&mut w);
    let versions = |w: &mut World| {
        let bytes = w.ask(&ApiVersionsRequest::default(), 3);
        let r: ApiVersionsResponse<'_> = read(&bytes, 3);
        r.api_keys.iter().find(|a| a.api_key == 22).unwrap().max_version
    };
    let guest = |w: &mut World, two_phase| {
        let number = w.send_from(GUEST, &init(two_phase, false), 6);
        began(&w.hear(number)).map(|_| ())
    };
    let allow = |w: &mut World, action: Action| {
        let creation = AclCreation {
            resource_type: Kind::Transaction as i8,
            resource_name: NAME,
            resource_pattern_type: 3,
            principal: "User:guest",
            host: "*",
            operation: action as i8,
            permission_type: 3,
        };
        let bytes = w.ask(&CreateAclsRequest { creations: vec![creation] }, 3);
        assert_eq!(read::<CreateAclsResponse<'_>>(&bytes, 3).results[0].error_code, 0);
    };
    assert_eq!((versions(&mut w), began(&w.ask(&init(true, false), 6))), (5, Err(53)));
    allow(&mut w, Action::Write);
    assert_eq!((guest(&mut w, false), guest(&mut w, true)), (Ok(()), Err(53)));
    assert_eq!(tools::set(&mut w, SETTING, Some("true")), 0);
    assert_eq!((versions(&mut w), began(&w.ask(&init(true, false), 6)).is_ok()), (6, true));
    assert_eq!((guest(&mut w, false), guest(&mut w, true)), (Ok(()), Err(53)));
    allow(&mut w, Action::TwoPhaseCommit);
    assert_eq!(guest(&mut w, true), Ok(()));
    assert_eq!(tools::set(&mut w, SETTING, None), 0);
    assert_eq!((versions(&mut w), guest(&mut w, true)), (5, Err(53)));
}

/// Writes a batch as this producer. Returns the error.
fn write(w: &mut World, id: Id, number: u64, sequence: i32) -> i16 {
    let bytes = build(w, (1, number), Some((id, sequence)));
    let answer = w.ask(&produce(Some(NAME), 0, &bytes), 12);
    read::<ProduceResponse<'_>>(&answer, 12).responses[0].partition_responses[0].error_code
}

/// Whoever asks once more gets the same answer. But one that asks for something else with an id of before does not get it that way: neither a
/// transaction without a time limit, nor one that is kept while its producer still writes.
#[test]
fn only_the_same_question_is_a_repetition() {
    let mut w = tools::world(23);
    tools::with_topic(&mut w);
    assert_eq!(tools::set(&mut w, SETTING, Some("true")), 0);
    let was = |id: Id, r| InitProducerIdRequest { producer_id: id.0, producer_epoch: id.1, ..r };
    let (first, _) = began(&w.ask(&init(true, false), 6)).unwrap();
    let r: EndTxnResponse = read(&w.ask(&end(first, true), 5), 5);
    let writer = (r.producer_id, r.producer_epoch);
    assert_eq!((r.error_code, writer), (0, (first.0, first.1 + 1)));
    assert_eq!(began(&w.ask(&was(first, init(true, false)), 6)), Ok((writer, NOBODY)));
    assert_eq!(began(&w.ask(&was(first, init(false, false)), 6)), Err(90), "it has no time limit");
    assert_eq!(write(&mut w, writer, 1, 0), 0);
    for keep in [false, true] {
        assert_eq!(began(&w.ask(&was(first, init(true, keep)), 6)), Err(90), "its producer still writes");
    }
    assert_eq!(write(&mut w, writer, 2, RECORDS), 0);
    // The one who writes comes back itself, and did not hear the answer.
    let keeps = was(writer, init(true, true));
    let (new, open) = began(&w.ask(&keeps, 6)).unwrap();
    assert_eq!((new, open), ((writer.0, writer.1 + 1), writer));
    assert_eq!(began(&w.ask(&keeps, 6)), Ok((new, writer)));
    assert_eq!(began(&w.ask(&was(writer, init(true, false)), 6)), Err(90), "it was kept");
    assert_ne!(write(&mut w, writer, 3, 2 * RECORDS), 0);
    assert_ne!(write(&mut w, new, 3, 0), 0);
    assert_eq!(read::<EndTxnResponse>(&w.ask(&end(new, true), 5), 5).error_code, 0);
}

/// Turned off, nobody begins another one, whichever way it begins. What is open goes on until it is decided.
#[test]
fn nothing_new_begins_once_it_is_turned_off() {
    let mut w = tools::world(24);
    tools::with_topic(&mut w);
    let partitions = |id: Id| {
        use add_partitions_to_txn_request::AddPartitionsToTxnTopic;
        let topics = vec![AddPartitionsToTxnTopic { name: TOPIC, partitions: vec![0] }];
        AddPartitionsToTxnRequest {
            v3_and_below_transactional_id: NAME,
            v3_and_below_producer_id: id.0,
            v3_and_below_producer_epoch: id.1,
            v3_and_below_topics: topics,
            ..Default::default()
        }
    };
    let group = |id: Id| AddOffsetsToTxnRequest {
        transactional_id: NAME,
        producer_id: id.0,
        producer_epoch: id.1,
        group_id: "billing",
    };
    let positions = |id: Id| {
        use txn_offset_commit_request::*;
        let partitions = vec![TxnOffsetCommitRequestPartition { committed_offset: 1, ..Default::default() }];
        TxnOffsetCommitRequest {
            transactional_id: NAME,
            group_id: "billing",
            producer_id: id.0,
            producer_epoch: id.1,
            generation_id_or_member_epoch: -1,
            topics: vec![TxnOffsetCommitRequestTopic { name: TOPIC, partitions, ..Default::default() }],
            ..Default::default()
        }
    };
    let all = |w: &mut World, id: Id, number, sequence| {
        let a = w.ask(&partitions(id), 3);
        let a: AddPartitionsToTxnResponse<'_> = read(&a, 3);
        let b = w.ask(&group(id), 3);
        let c = w.ask(&positions(id), 5);
        let c: TxnOffsetCommitResponse<'_> = read(&c, 5);
        let (a, c) = (&a.results_by_topic_v3_and_below[0].results_by_partition[0], &c.topics[0].partitions[0]);
        let b = read::<AddOffsetsToTxnResponse>(&b, 3).error_code;
        [write(w, id, number, sequence), a.partition_error_code, b, c.error_code]
    };
    assert_eq!(tools::set(&mut w, SETTING, Some("true")), 0);
    let (id, _) = began(&w.ask(&init(true, false), 6)).unwrap();
    assert_eq!(tools::set(&mut w, SETTING, None), 0);
    assert_eq!(all(&mut w, id, 1, 0), [53; 4]);
    assert_eq!(tools::describe(&mut w, &[NAME]).unwrap().remove(0).state, "Empty");
    assert_eq!(tools::set(&mut w, SETTING, Some("true")), 0);
    assert_eq!(write(&mut w, id, 1, 0), 0);
    assert_eq!(tools::set(&mut w, SETTING, None), 0);
    assert_eq!(all(&mut w, id, 2, RECORDS), [0; 4]);
    let r: EndTxnResponse = read(&w.ask(&end(id, true), 5), 5);
    assert_eq!(r.error_code, 0);
    assert_eq!(all(&mut w, (r.producer_id, r.producer_epoch), 3, 0), [53; 4]);
    // Without two phases the program goes on.
    let (id, _) = began(&w.ask(&init(false, false), 6)).unwrap();
    assert_eq!(all(&mut w, id, 3, 0), [0; 4]);
}

/// It stays open for months and over starts of the server, whoever asks sees that, and the one way to end it from outside is the name.
#[test]
fn it_stays_open_until_somebody_decides() {
    let mut w = tools::world(22);
    tools::with_topic(&mut w);
    assert_eq!(tools::set(&mut w, SETTING, Some("true")), 0);
    for commit in [Some(true), Some(false), None] {
        let (id, open) = began(&w.ask(&init(true, true), 6)).unwrap();
        assert_eq!(open, NOBODY);
        let bytes = build(&mut w, (1, 1), Some((id, 0)));
        w.ask(&produce(Some(NAME), 0, &bytes), 12);
        // Turned off, it is still the same for what is open.
        assert_eq!(tools::set(&mut w, SETTING, None), 0);
        w.pass(2_000 * HOUR);
        w.end_with(crate::files::End::Power);
        w.start(true);
        w.pass(2_000 * HOUR);
        let shown = tools::describe(&mut w, &[NAME]).unwrap().remove(0);
        assert_eq!((&*shown.state, shown.id, shown.timeout, shown.parts), ("Ongoing", id, i32::MAX, vec![0]));
        assert_eq!(tools::set(&mut w, SETTING, Some("true")), 0);
        // Somebody who does not know of two phases does not take it over.
        assert_eq!(began(&w.ask(&init(false, true), 6)), Err(48));
        let before = batches(&w.ask(&fetch(0, 0, true, 1 << 20, 0), 11), 0).0.len();
        let Some(commit) = commit else {
            // `kafka-transactions.sh forceTerminateTransaction` asks for this.
            assert_eq!(began(&w.ask(&init(false, false), 6)).map(|b| b.1), Ok(NOBODY));
            assert_eq!(tools::describe(&mut w, &[NAME]).unwrap().remove(0).state, "Empty");
            assert_eq!(batches(&w.ask(&fetch(0, 0, true, 1 << 20, 0), 11), 0).0.len(), before);
            return;
        };
        for _ in 0..2 {
            let (new, open) = began(&w.ask(&init(true, true), 6)).unwrap();
            assert_eq!((open, new.0), (id, id.0));
            assert!(new.1 > id.1);
            // It can only be decided, not go on.
            let bytes = build(&mut w, (1, 2), Some((new, 0)));
            let r = w.ask(&produce(Some(NAME), 0, &bytes), 12);
            assert_ne!(read::<ProduceResponse<'_>>(&r, 12).responses[0].partition_responses[0].error_code, 0);
        }
        let (new, _) = began(&w.ask(&init(true, true), 6)).unwrap();
        assert_ne!(read::<EndTxnResponse>(&w.ask(&end(id, commit), 5), 5).error_code, 0, "the first one is over");
        assert_eq!(read::<EndTxnResponse>(&w.ask(&end(new, commit), 5), 5).error_code, 0);
        let after = batches(&w.ask(&fetch(0, 0, true, 1 << 20, 0), 11), 0).0.len();
        assert_eq!(after - before, commit as usize);
    }
}
