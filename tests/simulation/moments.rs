//! Moments that chance hardly ever finds. Each is told from beginning to end here, in worlds that differ in everything else.
use crate::world::{HONEST, World};
use velocior::{
    archive::Slice,
    core::Answer,
    protocol::{
        batch,
        error::Error,
        messages::{
            create_partitions_request::*, create_topics_request::*, fetch_request::*, join_group_request::*,
            produce_request::*, sync_group_request::*, *,
        },
        request::hear,
        wire::Records,
    },
};

/// The cleaner goes by a list of partitions from a while ago, and a new one has got its first records since then.
#[test]
fn a_new_partition_is_not_taken_for_a_deleted_one() {
    let mut worlds = (1..100).map(World::new).filter(World::durable);
    for mut w in worlds.by_ref().take(5) {
        w.start(true);
        w.hold_cleaner(true);
        let name = "new";
        let topic = CreatableTopic { name, num_partitions: 3, replication_factor: 1, ..Default::default() };
        w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        let grow = |w: &mut World, count| {
            let topics = vec![CreatePartitionsTopic { name, count, assignments: None }];
            w.ask(&CreatePartitionsRequest { topics, timeout_ms: 1000, validate_only: false }, 1);
        };
        // This leaves two places for later ones, and the next list still says that nobody has them.
        grow(&mut w, 4);
        w.pass(5000);
        grow(&mut w, 5);
        let (before, mut count) = (w.segments(), 0);
        while w.segments() < before + 2 {
            let one = batch::build(&[(w.now.wall, b"", &[1; 5000])], -1, -1, -1);
            let partition_data = vec![PartitionProduceData { index: 4, records: Records::Here(&one) }];
            let topic_data = vec![TopicProduceData { name, partition_data, ..Default::default() }];
            let bytes = w.ask(&ProduceRequest { acks: -1, timeout_ms: 1000, topic_data, ..Default::default() }, 7);
            let r: ProduceResponse<'_> = hear(&bytes, 7).unwrap().1;
            assert_eq!(r.responses[0].partition_responses[0].base_offset, count);
            count += 1;
        }
        w.hold_cleaner(false);
        while w.turn() {}

        // After a start, only what is on the disk is left.
        w.end();
        w.start(true);
        let partitions = vec![FetchPartition { partition: 4, partition_max_bytes: 1, ..Default::default() }];
        let topics = vec![FetchTopic { topic: name, partitions, ..Default::default() }];
        let bytes = w.ask(&FetchRequest { max_bytes: 1, topics, ..Default::default() }, 11);
        let r: FetchResponse<'_> = hear(&bytes, 11).unwrap().1;
        let Records::Here(records) = r.responses[0].partitions[0].records else { panic!("the records are gone") };
        assert_eq!(batch::split(records).next().unwrap().0.base, 0);
    }
    assert!(worlds.next().is_some(), "too few of them keep everything on the disk");
}

/// Writes records that are all different to the first partition of a topic, until there are so many more segments.
fn fill(w: &mut World, name: &str, more: usize) -> Vec<Vec<u8>> {
    let (end, mut all) = (w.segments() + more, Vec::new());
    while w.segments() < end {
        // With what comes around them, they fill two blocks of the journal. So it pays to leave them where they are.
        let value: Vec<u8> = (0..1000).flat_map(|_| w.random.draw().to_le_bytes()).collect();
        let one = batch::build(&[(w.now.wall, b"", &value)], -1, -1, -1);
        let partition_data = vec![PartitionProduceData { index: 0, records: Records::Here(&one) }];
        let topic_data = vec![TopicProduceData { name, partition_data, ..Default::default() }];
        let bytes = w.ask(&ProduceRequest { acks: -1, timeout_ms: 1000, topic_data, ..Default::default() }, 7);
        assert_eq!(hear::<ProduceResponse<'_>>(&bytes, 7).unwrap().1.responses[0].partition_responses[0].error_code, 0);
        all.push(one);
    }
    all
}

/// Whether there are records in this answer. They have to be the first ones that were sent.
fn is_right(bytes: &[u8], sent: &[Vec<u8>]) -> bool {
    let r: FetchResponse<'_> = hear(bytes, 11).unwrap().1;
    let p = &r.responses[0].partitions[0];
    let Records::Here(records) = p.records else { panic!("no records") };
    for ((i, (b, one)), sent) in batch::split(records).enumerate().zip(sent) {
        assert!(b.base == i as i64 && one[batch::COVERED..] == sent[batch::COVERED..], "other records");
    }
    assert!([Error::None, Error::OffsetOutOfRange].iter().any(|e| e.code() == p.error_code));
    !records.is_empty()
}

/// A client can take its time to read an answer. Until then its records can become too old, and their file is used for new ones.
#[test]
fn records_on_their_way_outlast_their_file() {
    let mut count = 0;
    for seed in 1..=16 {
        let mut w = World::new(seed);
        w.start(true);
        w.hold_cleaner(true);
        let (name, configs) = ("old", vec![CreatableTopicConfig { name: "retention.bytes", value: Some("1") }]);
        let topic = CreatableTopic { name, num_partitions: 1, replication_factor: 1, configs, ..Default::default() };
        w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        let all = fill(&mut w, name, 4);
        let ask = |w: &mut World| {
            let partitions = vec![FetchPartition { partition_max_bytes: 1 << 20, ..Default::default() }];
            let topics = vec![FetchTopic { topic: name, partitions, ..Default::default() }];
            w.send(&FetchRequest { max_bytes: 1 << 20, topics, ..Default::default() }, 11)
        };
        // Several at the same moment, for a file that nobody has read yet.
        let mut asked: Vec<u64> = (0..3).map(|_| ask(&mut w)).collect();
        while asked.iter().any(|n| w.answers.iter().all(|a| a.0 != *n)) {
            if !w.turn() {
                w.pass(1);
            }
        }
        let is_there =
            |a: &Answer| matches!(a, Answer::Fetched(f) if f.slices().iter().any(|s| matches!(s, Slice::There(_))));
        let stays = w.model.names().iter().any(|p| p.extension().is_some_and(|x| x == "index"));
        count += (stays && w.answers.iter().all(|a| is_there(&a.1))) as usize;

        // Some of them have it by then.
        asked.retain(|n| w.random.below(2) == 0 || !is_right(&w.hear(*n), &all));
        w.hold_cleaner(false);
        // The next chunks take the files that were free last.
        for _ in 0..4 {
            w.pass(11_000);
            // Others come while the records are deleted.
            asked.extend((0..3).map(|_| ask(&mut w)));
            while w.turn() {}
            fill(&mut w, name, 2);
        }
        for number in asked {
            is_right(&w.hear(number), &all);
        }
    }
    assert!(count >= 3, "only {count} times they came right from the file of a chunk");
}

/// Somebody in a group: the id it got, and the name it gave itself.
struct Member {
    id: String,
    instance: Option<&'static str>,
    /// How long it may be silent, and how long the others wait for it to join again.
    times: [i32; 2],
}

/// A group, and what its members do.
struct Group {
    w: World,
    generation: i32,
}

impl Group {
    fn join(&mut self, m: &Member) -> u64 {
        let line = self.w.connect(HONEST);
        self.join_on(line, m)
    }

    fn join_on(&mut self, line: u64, m: &Member) -> u64 {
        let request = JoinGroupRequest {
            group_id: "g",
            session_timeout_ms: m.times[0],
            rebalance_timeout_ms: m.times[1],
            member_id: &m.id,
            group_instance_id: m.instance,
            protocol_type: "consumer",
            protocols: vec![JoinGroupRequestProtocol { name: "range", metadata: b"" }],
            ..Default::default()
        };
        self.w.send_on(line, &request, if m.instance.is_some() { 5 } else { 3 })
    }

    /// The answer to a request to join. Returns whether this member decides for the others.
    fn joined(&mut self, m: &mut Member, number: u64) -> Result<bool, i16> {
        let bytes = self.w.hear(number);
        let r: JoinGroupResponse<'_> = hear(&bytes, if m.instance.is_some() { 5 } else { 3 }).unwrap().1;
        if r.error_code != 0 {
            return Err(r.error_code);
        }
        (self.generation, m.id) = (r.generation_id, r.member_id.into());
        Ok(r.leader == r.member_id)
    }

    /// Asks for the part of a member. Whoever decides says what the parts are: the id of whoever has it.
    fn sync(&mut self, m: &Member, all: &[&Member]) -> Result<String, i16> {
        let one = |m: &&&Member| m.id.clone();
        let ids: Vec<String> = all.iter().map(|m| one(&m)).collect();
        let parts = ids.iter().map(|id| SyncGroupRequestAssignment { member_id: id, assignment: id.as_bytes() });
        let request = SyncGroupRequest {
            group_id: "g",
            generation_id: self.generation,
            member_id: &m.id,
            group_instance_id: m.instance,
            assignments: parts.collect(),
            ..Default::default()
        };
        let bytes = self.w.ask(&request, 3);
        let r: SyncGroupResponse<'_> = hear(&bytes, 3).unwrap().1;
        if r.error_code == 0 { Ok(String::from_utf8_lossy(r.assignment).into()) } else { Err(r.error_code) }
    }

    fn heartbeat(&mut self, m: &Member) -> i16 {
        let (generation_id, member_id) = (self.generation, &m.id[..]);
        let request = HeartbeatRequest { group_id: "g", generation_id, member_id, group_instance_id: m.instance };
        let bytes = self.w.ask(&request, 3);
        hear::<HeartbeatResponse>(&bytes, 3).unwrap().1.error_code
    }

    fn count(&mut self) -> usize {
        let bytes = self.w.ask(&DescribeGroupsRequest { groups: vec!["g"], ..Default::default() }, 4);
        hear::<DescribeGroupsResponse<'_>>(&bytes, 4).unwrap().1.groups[0].members.len()
    }

    /// Two members in a group where everything is decided. The first one is who decides.
    fn new(seed: u64, instances: [Option<&'static str>; 2], times: [i32; 2]) -> (Group, [Member; 2]) {
        let mut g = Group { w: World::new(seed), generation: 0 };
        g.w.start(true);
        let mut all = instances.map(|instance| Member { id: String::new(), instance, times });
        let numbers = [g.join(&all[0]), g.join(&all[1])];
        let first = g.joined(&mut all[0], numbers[0]).unwrap();
        let second = g.joined(&mut all[1], numbers[1]).unwrap();
        assert!(first != second && g.generation == 1);
        if second {
            all.swap(0, 1);
        }
        g.agree(&all);
        (g, all)
    }

    fn agree(&mut self, all: &[Member; 2]) {
        assert_eq!(self.sync(&all[0], &[&all[0], &all[1]]).as_ref(), Ok(&all[0].id));
        assert_eq!(self.sync(&all[1], &[]).as_ref(), Ok(&all[1].id));
    }

    fn pass(&mut self, time: i64) {
        self.w.pass(time);
        while self.w.turn() {}
    }
}

/// Everybody has to join again.
const AGAIN: i16 = 27;

/// One with a name of its own keeps its place while its program starts again, for as long as its session lasts. When it comes back, it has as much
/// time as everybody else to ask for its part.
#[test]
fn a_member_with_a_name_can_come_back_late() {
    for seed in 1..=20 {
        let (mut g, [mut first, mut second]) = Group::new(seed, [Some("a"), Some("b")], [20_000, 1000]);
        for round in 2..=3 {
            // A new round begins without the second one.
            let number = g.join(&first);
            assert_eq!((g.joined(&mut first, number), g.generation), (Ok(true), round));
            assert!(g.sync(&first, &[&first, &second]).is_ok());
            // By now it should have asked, if it had heard of the round.
            g.pass(3000);
            assert_eq!(g.heartbeat(&first), 0);
            let number = g.join(&second);
            assert_eq!((g.joined(&mut second, number), g.generation), (Ok(false), round));
            if round == 2 {
                assert_eq!(g.sync(&second, &[]).as_ref(), Ok(&second.id));
            }
        }
        // It has heard of the third one, and still does not ask.
        g.pass(900);
        assert_eq!(g.heartbeat(&first), 0);
        g.pass(200);
        assert_eq!((g.heartbeat(&first), g.count()), (AGAIN, 1));
    }
}

/// Whoever waits for the group is there for as long as its connection lasts, and then for one more session.
#[test]
fn a_member_whose_connection_breaks_can_come_back() {
    for seed in 1..=20 {
        let (mut g, [mut first, mut second]) = Group::new(seed, [None, None], [10_000, 60_000]);
        // The other one has not noticed that everybody has to join again, and is still there.
        let number = g.join(&first);
        for _ in 0..3 {
            g.pass(3000);
            assert_eq!(g.heartbeat(&second), AGAIN);
        }
        g.w.break_off(number);
        g.pass(5000);
        assert_eq!((g.heartbeat(&second), g.count()), (AGAIN, 2));
        let numbers = [g.join(&first), g.join(&second)];
        assert_eq!((g.joined(&mut first, numbers[0]), g.joined(&mut second, numbers[1])), (Ok(true), Ok(false)));
        assert_eq!(g.generation, 2);
        g.agree(&[first, second]);
    }
}

#[test]
fn a_member_that_does_not_come_back_is_out_after_a_session() {
    for seed in 1..=20 {
        let (mut g, [first, second]) = Group::new(seed, [None, None], [10_000, 60_000]);
        let number = g.join(&first);
        g.pass(1000);
        g.w.break_off(number);
        for left in [2, 2, 2, 1] {
            g.pass(3000);
            assert_eq!((g.heartbeat(&second), g.count()), (AGAIN, left));
        }
    }
}

/// Whoever was gone when its answer came has not heard it, and has all of the time to ask for its part once it hears the next one.
#[test]
fn a_member_that_missed_its_answer_has_its_full_time_again() {
    for seed in 1..=20 {
        let (mut g, [mut first, mut second]) = Group::new(seed, [None, None], [20_000, 1000]);
        let (line, number) = (g.w.connect(HONEST), g.join(&first));
        g.pass(10);
        let other = g.join_on(line, &second);
        assert_eq!((g.joined(&mut first, number), g.joined(&mut second, other)), (Ok(true), Ok(false)));
        g.w.hang_up(line);
        assert!(g.sync(&first, &[&first, &second]).is_ok());
        g.pass(900);
        let number = g.join(&second);
        assert_eq!((g.joined(&mut second, number), g.generation), (Ok(false), 2));
        g.pass(900);
        assert_eq!((g.count(), g.sync(&second, &[]).as_ref()), (2, Ok(&second.id)));
    }
}
