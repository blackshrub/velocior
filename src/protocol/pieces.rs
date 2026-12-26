//! A request that names very many things would keep everybody else waiting while it is worked on. It is cut into pieces here, each of them small
//! and a request of its own, and their answers are joined again. Both happen outside the core.
use super::{
    messages::*,
    request::{Body, hear, respond},
    wire::Message,
};

/// How much work a piece may be, in steps of about a quarter of a microsecond.
pub const PIECE: usize = 1000;
/// The work for a topic whose settings the answer lists.
const SETTINGS: usize = 40;

/// How much work a request is that names so many things.
pub fn work(body: &Body<'_>, named: usize) -> usize {
    let settings = match body {
        Body::CreateTopics(r) => r.topics.len(),
        Body::DescribeConfigs(r) => r.resources.len(),
        _ => 0,
    };
    named + SETTINGS * settings
}

/// Something out of a piece, and how far it goes on with the end of the piece before: 0 not at all, 1 if the cut went through an entry of the
/// list, 2 if it also went through an entry of that entry.
type Part<T> = (u8, T);

/// Cuts a list so that each part is `most` work, or a single entry.
fn flat<T>(list: Vec<T>, most: usize, work: impl Fn(&T) -> usize) -> Vec<Part<Vec<T>>> {
    pack(list.into_iter().map(|x| (0, x)), most, work)
}

fn pack<T>(list: impl Iterator<Item = Part<T>>, most: usize, work: impl Fn(&T) -> usize) -> Vec<Part<Vec<T>>> {
    let (mut parts, mut room) = (Vec::new(), 0);
    for (goes_on, x) in list {
        let n = work(&x);
        if n > room || parts.is_empty() {
            parts.push((goes_on, Vec::new()));
            room = most;
        }
        room = room.saturating_sub(n);
        parts.last_mut().unwrap().1.push(x);
    }
    parts
}

/// Cuts a list of lists. An entry that does not fit into a part goes on in the next one.
fn nested<T: Clone, P>(list: Vec<T>, most: usize, inner: fn(&mut T) -> &mut Vec<P>) -> Vec<Part<Vec<T>>> {
    let (mut parts, mut room) = (vec![(0, Vec::new())], most);
    for mut x in list {
        let mut left = std::mem::take(inner(&mut x)).into_iter();
        for goes_on in [0].into_iter().chain(std::iter::repeat(1)) {
            if room < 2 {
                parts.push((goes_on, Vec::new()));
                room = most.max(2);
            }
            let mut one = x.clone();
            *inner(&mut one) = left.by_ref().take(room - 1).collect();
            room -= 1 + inner(&mut one).len();
            parts.last_mut().unwrap().1.push(one);
            if left.len() == 0 {
                break;
            }
        }
    }
    parts
}

/// Cuts a request, if that is possible for its kind. The things it names keep their order.
pub fn cut(body: Body<'static>, most: usize) -> Vec<Part<Body<'static>>> {
    macro_rules! parts {
        ($kind:ident $request:ident $r:ident.$list:ident: $cut:expr) => {{
            let $list = std::mem::take(&mut $r.$list);
            // Some requests have nothing but their list.
            #[allow(clippy::needless_update)]
            let one = |$list| Body::$kind($request { $list, ..$r.clone() });
            $cut.into_iter().map(|(goes_on, list)| (goes_on, one(list))).collect()
        }};
    }
    match body {
        Body::Produce(mut r) => {
            parts!(Produce ProduceRequest r.topic_data: nested(topic_data, most, |t| &mut t.partition_data))
        }
        Body::ListOffsets(mut r) => {
            parts!(ListOffsets ListOffsetsRequest r.topics: nested(topics, most, |t| &mut t.partitions))
        }
        Body::OffsetCommit(mut r) => {
            parts!(OffsetCommit OffsetCommitRequest r.topics: nested(topics, most, |t| &mut t.partitions))
        }
        Body::OffsetDelete(mut r) => {
            parts!(OffsetDelete OffsetDeleteRequest r.topics: nested(topics, most, |t| &mut t.partitions))
        }
        Body::DeleteRecords(mut r) => {
            parts!(DeleteRecords DeleteRecordsRequest r.topics: nested(topics, most, |t| &mut t.partitions))
        }
        Body::OffsetFetch(mut r) if r.groups.is_empty() => match r.topics.take() {
            None => vec![(0, Body::OffsetFetch(r))],
            Some(topics) => nested(topics, most, |t| &mut t.partition_indexes)
                .into_iter()
                .map(|(n, topics)| (n, Body::OffsetFetch(OffsetFetchRequest { topics: Some(topics), ..r.clone() })))
                .collect(),
        },
        Body::OffsetFetch(mut r) => {
            use offset_fetch_request::OffsetFetchRequestGroup as Group;
            let one = |mut g: Group<'static>| match g.topics.take() {
                None => vec![(0, g)],
                Some(topics) => (0..)
                    .zip(nested(topics, most, |t| &mut t.partition_indexes))
                    .map(|(i, (n, topics))| (n + (i > 0) as u8, Group { topics: Some(topics), ..g.clone() }))
                    .collect(),
            };
            let work = |g: &Group| 1 + g.topics.iter().flatten().map(|t| 1 + t.partition_indexes.len()).sum::<usize>();
            parts!(OffsetFetch OffsetFetchRequest r.groups: pack(groups.into_iter().flat_map(one), most, work))
        }
        Body::Metadata(mut r) => match r.topics.take() {
            None => vec![(0, Body::Metadata(r))],
            // An empty list has a meaning of its own.
            Some(topics) if topics.is_empty() => {
                vec![(0, Body::Metadata(MetadataRequest { topics: Some(topics), ..r }))]
            }
            Some(topics) => flat(topics, most, |_| 1)
                .into_iter()
                .map(|(n, topics)| (n, Body::Metadata(MetadataRequest { topics: Some(topics), ..r.clone() })))
                .collect(),
        },
        Body::CreateTopics(mut r) => {
            parts!(CreateTopics CreateTopicsRequest r.topics: flat(topics, most, |t| SETTINGS + t.configs.len() + t.assignments.len()))
        }
        Body::DescribeConfigs(mut r) => {
            parts!(DescribeConfigs DescribeConfigsRequest r.resources: flat(resources, most, |t| SETTINGS + t.configuration_keys.as_ref().map_or(0, Vec::len)))
        }
        Body::AlterConfigs(mut r) => {
            parts!(AlterConfigs AlterConfigsRequest r.resources: flat(resources, most, |t| 1 + t.configs.len()))
        }
        Body::IncrementalAlterConfigs(mut r) => {
            parts!(IncrementalAlterConfigs IncrementalAlterConfigsRequest r.resources: flat(resources, most, |t| 1 + t.configs.len()))
        }
        Body::CreatePartitions(mut r) => {
            parts!(CreatePartitions CreatePartitionsRequest r.topics: flat(topics, most, |t| 1 + t.assignments.as_ref().map_or(0, Vec::len)))
        }
        Body::DeleteTopics(mut r) if r.topic_names.is_empty() => {
            parts!(DeleteTopics DeleteTopicsRequest r.topics: flat(topics, most, |_| 1))
        }
        Body::DeleteTopics(mut r) => {
            parts!(DeleteTopics DeleteTopicsRequest r.topic_names: flat(topic_names, most, |_| 1))
        }
        Body::DescribeGroups(mut r) => {
            parts!(DescribeGroups DescribeGroupsRequest r.groups: flat(groups, most, |_| 1))
        }
        Body::DeleteGroups(mut r) => {
            parts!(DeleteGroups DeleteGroupsRequest r.groups_names: flat(groups_names, most, |_| 1))
        }
        Body::FindCoordinator(mut r) => {
            parts!(FindCoordinator FindCoordinatorRequest r.coordinator_keys: flat(coordinator_keys, most, |_| 1))
        }
        Body::LeaveGroup(mut r) => {
            parts!(LeaveGroup LeaveGroupRequest r.members: flat(members, most, |_| 1))
        }
        other => vec![(0, other)],
    }
}

/// Adds a list of lists to another one. If the cut went through an entry, its two parts become one again. An answer that is an error for
/// everything may have an empty list.
fn close_up<T, P>(to: &mut Vec<T>, from: Vec<T>, goes_on: bool, inner: impl Fn(&mut T) -> &mut Vec<P>) {
    let mut from = from.into_iter();
    if goes_on
        && let Some(last) = to.last_mut()
        && let Some(mut first) = from.next()
    {
        inner(last).append(inner(&mut first));
    }
    to.extend(from);
}

/// Makes one answer of those to all pieces of a request.
pub fn join(key: i16, version: i16, parts: &[Part<Vec<u8>>]) -> Vec<u8> {
    macro_rules! joined {
        ($response:ident, |$one:ident, $next:ident, $goes_on:ident| $add:expr) => {{
            let answer = "our own answer";
            let mut all = parts.iter().map(|p| (p.0, hear::<$response>(&p.1[4..], version).ok().expect(answer)));
            let (_, (correlation, mut $one)) = all.next().unwrap();
            #[allow(unused_mut)]
            for ($goes_on, (_, mut $next)) in all {
                $add;
            }
            respond(&$one, version, correlation).buf
        }};
    }
    fn worst(one: &mut i16, next: i16) {
        *one = if *one == 0 { next } else { *one };
    }
    match key {
        ProduceRequest::KEY => {
            joined!(ProduceResponse, |a, b, n| close_up(&mut a.responses, b.responses, n > 0, |t| &mut t
                .partition_responses))
        }
        ListOffsetsRequest::KEY => {
            joined!(ListOffsetsResponse, |a, b, n| close_up(&mut a.topics, b.topics, n > 0, |t| &mut t.partitions))
        }
        OffsetCommitRequest::KEY => {
            joined!(OffsetCommitResponse, |a, b, n| close_up(&mut a.topics, b.topics, n > 0, |t| &mut t.partitions))
        }
        DeleteRecordsRequest::KEY => {
            joined!(DeleteRecordsResponse, |a, b, n| close_up(&mut a.topics, b.topics, n > 0, |t| &mut t.partitions))
        }
        OffsetDeleteRequest::KEY => joined!(OffsetDeleteResponse, |a, b, n| {
            worst(&mut a.error_code, b.error_code);
            close_up(&mut a.topics, b.topics, n > 0, |t| &mut t.partitions)
        }),
        OffsetFetchRequest::KEY => joined!(OffsetFetchResponse, |a, b, n| {
            worst(&mut a.error_code, b.error_code);
            // Either there are groups, or the topics of one group.
            close_up(&mut a.topics, b.topics, n > 0 && a.groups.is_empty(), |t| &mut t.partitions);
            let mut groups = b.groups.into_iter();
            if n > 0
                && let Some(last) = a.groups.last_mut()
                && let Some(first) = groups.next()
            {
                worst(&mut last.error_code, first.error_code);
                close_up(&mut last.topics, first.topics, n > 1, |t| &mut t.partitions);
            }
            a.groups.extend(groups)
        }),
        LeaveGroupRequest::KEY => joined!(LeaveGroupResponse, |a, b, _n| {
            worst(&mut a.error_code, b.error_code);
            a.members.append(&mut b.members)
        }),
        MetadataRequest::KEY => joined!(MetadataResponse, |a, b, _n| a.topics.append(&mut b.topics)),
        CreateTopicsRequest::KEY => joined!(CreateTopicsResponse, |a, b, _n| a.topics.append(&mut b.topics)),
        DescribeConfigsRequest::KEY => joined!(DescribeConfigsResponse, |a, b, _n| a.results.append(&mut b.results)),
        AlterConfigsRequest::KEY => joined!(AlterConfigsResponse, |a, b, _n| a.responses.append(&mut b.responses)),
        IncrementalAlterConfigsRequest::KEY => {
            joined!(IncrementalAlterConfigsResponse, |a, b, _n| a.responses.append(&mut b.responses))
        }
        CreatePartitionsRequest::KEY => {
            joined!(CreatePartitionsResponse, |a, b, _n| a.results.append(&mut b.results))
        }
        DeleteTopicsRequest::KEY => joined!(DeleteTopicsResponse, |a, b, _n| a.responses.append(&mut b.responses)),
        DescribeGroupsRequest::KEY => joined!(DescribeGroupsResponse, |a, b, _n| a.groups.append(&mut b.groups)),
        DeleteGroupsRequest::KEY => joined!(DeleteGroupsResponse, |a, b, _n| a.results.append(&mut b.results)),
        FindCoordinatorRequest::KEY => {
            joined!(FindCoordinatorResponse, |a, b, _n| a.coordinators.append(&mut b.coordinators))
        }
        _ => unreachable!("no request of this kind is cut"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        buf::Buf,
        protocol::{
            request::{Request, ask},
            wire::Records,
        },
    };
    use std::sync::Arc;

    fn read<'a, M: Message<'a>>(message: &M, version: i16) -> Request {
        let bytes = ask(message, version, 5, "c");
        let mut buf = Buf::new(bytes.len() - 4);
        buf.copy_from_slice(&bytes[4..]);
        Request::read(Arc::new(buf)).unwrap()
    }

    #[test]
    fn a_large_request_is_cut_and_its_answers_are_joined() {
        use offset_commit_request::*;
        let part = |n| OffsetCommitRequestPartition { partition_index: n, committed_offset: 1, ..Default::default() };
        let topic =
            |name, n| OffsetCommitRequestTopic { name, partitions: (0..n).map(part).collect(), ..Default::default() };
        // The same name twice stays two entries, also where the cut goes between them.
        let topics = vec![topic("a", 25), topic("b", 0), topic("b", 3), topic("d", 4), topic("d", 9)];
        let whole = OffsetCommitRequest { group_id: "g", topics, ..Default::default() };
        let pieces = read(&whole, 8).pieces(10);
        let mut parts = Vec::new();
        for p in &pieces {
            let Body::OffsetCommit(r) = p.body() else { panic!() };
            assert!(p.work() <= 10 && r.group_id == "g");
            let topics = r.topics.iter().map(|t| offset_commit_response::OffsetCommitResponseTopic {
                name: t.name,
                partitions: (t.partitions.iter())
                    .map(|p| offset_commit_response::OffsetCommitResponsePartition {
                        partition_index: p.partition_index,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            });
            let answer = OffsetCommitResponse { topics: topics.collect(), ..Default::default() };
            parts.push((p.goes_on, respond(&answer, 8, 5).buf));
        }
        let whole = join(OffsetCommitRequest::KEY, 8, &parts);
        let (correlation, answer) = hear::<OffsetCommitResponse>(&whole[4..], 8).ok().unwrap();
        assert_eq!(correlation, 5);
        let all: Vec<_> = answer.topics.iter().map(|t| (t.name, t.partitions.len())).collect();
        assert_eq!(all, [("a", 25), ("b", 0), ("b", 3), ("d", 4), ("d", 9)]);
        assert!((0..25).eq(answer.topics[0].partitions.iter().map(|p| p.partition_index)));
    }

    #[test]
    fn each_piece_keeps_its_batches() {
        use produce_request::*;
        let good = crate::protocol::batch::build(&[(0, b"", b"x")], -1, -1, -1);
        let part = |index| PartitionProduceData {
            index,
            // Every third is no batch.
            records: if index % 3 == 0 { Records::Here(b"nothing") } else { Records::Here(&good) },
        };
        let topic =
            |name, n| TopicProduceData { name, partition_data: (0..n).map(part).collect(), ..Default::default() };
        let whole = ProduceRequest { acks: 1, topic_data: vec![topic("a", 7), topic("b", 8)], ..Default::default() };
        let pieces = read(&whole, 9).pieces(4);
        assert!(pieces.len() > 3);
        for p in &pieces {
            let Body::Produce(r) = p.body() else { panic!() };
            let parts: Vec<_> = r.topic_data.iter().flat_map(|t| &t.partition_data).collect();
            assert_eq!(parts.len(), p.batches.len());
            parts.iter().zip(&p.batches).for_each(|(p, b)| assert_eq!(b.is_err(), p.index % 3 == 0));
        }
    }
}
