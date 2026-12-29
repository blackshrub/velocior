//! A request that names very many things would keep everybody else waiting while the core works on it. It is cut into pieces here, each of them
//! small and a request of its own, and their answers are joined again. Both happen outside the core, and only for requests that it does itself.
use super::{
    messages::*,
    request::{Body, hear, respond},
    wire::{Message, steps},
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

/// The same with the work that it is.
type Piece<T> = (u8, usize, T);

/// Cuts a list so that each part is `most` work, or a single entry.
fn flat<T>(list: Vec<T>, most: usize, work: impl Fn(&T) -> usize) -> Vec<Piece<Vec<T>>> {
    pack(list.into_iter().map(|x| (0, x)), most, work)
}

/// An empty list is a part too, because every request needs its answer.
fn pack<T>(list: impl Iterator<Item = Part<T>>, most: usize, work: impl Fn(&T) -> usize) -> Vec<Piece<Vec<T>>> {
    let mut parts = vec![(0, 0, Vec::new())];
    for (goes_on, x) in list {
        let n = work(&x);
        add(&mut parts, most, goes_on, n).push(x);
    }
    parts
}

/// The part that the next entry belongs to: the last one, or a new one if it has no room for so much work.
fn add<T>(parts: &mut Vec<Piece<Vec<T>>>, most: usize, goes_on: u8, work: usize) -> &mut Vec<T> {
    if parts.last().is_some_and(|p| !p.2.is_empty() && p.1 + work > most) {
        parts.push((goes_on, 0, Vec::new()));
    }
    let last = parts.last_mut().unwrap();
    last.1 += work;
    &mut last.2
}

/// Cuts a list of lists. An entry that does not fit into a part goes on in the next one, with its name and the work for that.
fn nested<T: Clone, P>(
    list: Vec<T>,
    most: usize,
    name: impl Fn(&T) -> &str,
    inner: fn(&mut T) -> &mut Vec<P>,
    work: impl Fn(&P) -> usize,
) -> Vec<Piece<Vec<T>>> {
    let mut parts = vec![(0, 0, Vec::new())];
    for mut x in list {
        let (own, mut left) = (1 + steps(name(&x)), std::mem::take(inner(&mut x)).into_iter().peekable());
        for goes_on in [0].into_iter().chain(std::iter::repeat(1)) {
            let (mut one, mut n) = (x.clone(), own);
            // At least one goes along with the name, or it would never end.
            if let Some(p) = left.next() {
                n += work(&p);
                inner(&mut one).push(p);
            }
            add(&mut parts, most, goes_on, n).push(one);
            let last = parts.last_mut().unwrap();
            let list = inner(last.2.last_mut().unwrap());
            while let Some(p) = left.next_if(|p| last.1 + work(p) <= most) {
                last.1 += work(&p);
                list.push(p);
            }
            if left.peek().is_none() {
                break;
            }
        }
    }
    parts
}

/// Cuts a request, if that is possible for its kind. The things it names keep their order.
pub fn cut(body: Body<'static>, most: usize) -> Vec<Piece<Body<'static>>> {
    macro_rules! parts {
        ($kind:ident $request:ident $r:ident.$list:ident: $cut:expr) => {{
            let $list = std::mem::take(&mut $r.$list);
            // Some requests have nothing but their list.
            #[allow(clippy::needless_update)]
            let one = |$list| Body::$kind($request { $list, ..$r.clone() });
            $cut.into_iter().map(|(goes_on, work, list)| (goes_on, work, one(list))).collect()
        }};
    }
    macro_rules! configs {
        ($t:ident) => {
            $t.configs.iter().map(|c| 1 + steps(c.name) + steps(c.value)).sum::<usize>()
        };
    }
    match body {
        Body::OffsetCommit(mut r) => {
            parts!(OffsetCommit OffsetCommitRequest r.topics: nested(topics, most, |t| t.name, |t| &mut t.partitions, |p| 1 + steps(p.committed_metadata)))
        }
        Body::TxnOffsetCommit(mut r) => {
            parts!(TxnOffsetCommit TxnOffsetCommitRequest r.topics: nested(topics, most, |t| t.name, |t| &mut t.partitions, |p| 1 + steps(p.committed_metadata)))
        }
        Body::OffsetDelete(mut r) => {
            parts!(OffsetDelete OffsetDeleteRequest r.topics: nested(topics, most, |t| t.name, |t| &mut t.partitions, |_| 1))
        }
        Body::AddPartitionsToTxn(mut r) => {
            parts!(AddPartitionsToTxn AddPartitionsToTxnRequest r.v3_and_below_topics: nested(v3_and_below_topics, most, |t| t.name, |t| &mut t.partitions, |_| 1))
        }
        Body::OffsetFetch(mut r) if r.groups.is_empty() => match r.topics.take() {
            None => vec![(0, 0, Body::OffsetFetch(r))],
            Some(topics) => nested(topics, most, |t| t.name, |t| &mut t.partition_indexes, |_| 1)
                .into_iter()
                .map(|(n, work, topics)| {
                    (n, work, Body::OffsetFetch(OffsetFetchRequest { topics: Some(topics), ..r.clone() }))
                })
                .collect(),
        },
        Body::OffsetFetch(mut r) => {
            use offset_fetch_request::OffsetFetchRequestGroup as Group;
            let own = |g: &Group| 1 + steps(g.group_id) + steps(g.member_id);
            let one = |mut g: Group<'static>| match g.topics.take() {
                None => vec![(0, g)],
                Some(topics) => (0..)
                    .zip(nested(topics, most.saturating_sub(own(&g)), |t| t.name, |t| &mut t.partition_indexes, |_| 1))
                    .map(|(i, (n, _, topics))| (n + (i > 0) as u8, Group { topics: Some(topics), ..g.clone() }))
                    .collect(),
            };
            let topics = |g: &Group| {
                g.topics.iter().flatten().map(|t| 1 + steps(t.name) + t.partition_indexes.len()).sum::<usize>()
            };
            let work = |g: &Group| own(g) + topics(g);
            parts!(OffsetFetch OffsetFetchRequest r.groups: pack(groups.into_iter().flat_map(one), most, work))
        }
        Body::CreateTopics(mut r) => {
            parts!(CreateTopics CreateTopicsRequest r.topics: flat(topics, most, |t| {
                let assigned = t.assignments.iter().map(|a| 1 + a.broker_ids.len()).sum::<usize>();
                1 + steps(t.name) + SETTINGS + configs!(t) + assigned
            }))
        }
        Body::AlterConfigs(mut r) => {
            parts!(AlterConfigs AlterConfigsRequest r.resources: flat(resources, most, |t| 1 + steps(t.resource_name) + configs!(t)))
        }
        Body::IncrementalAlterConfigs(mut r) => {
            parts!(IncrementalAlterConfigs IncrementalAlterConfigsRequest r.resources: flat(resources, most, |t| 1 + steps(t.resource_name) + configs!(t)))
        }
        Body::CreatePartitions(mut r) => {
            parts!(CreatePartitions CreatePartitionsRequest r.topics: flat(topics, most, |t| {
                1 + steps(t.name) + t.assignments.iter().flatten().map(|a| 1 + a.broker_ids.len()).sum::<usize>()
            }))
        }
        Body::DeleteTopics(mut r) if r.topic_names.is_empty() => {
            parts!(DeleteTopics DeleteTopicsRequest r.topics: flat(topics, most, |t| 1 + steps(t.name)))
        }
        Body::DeleteTopics(mut r) => {
            parts!(DeleteTopics DeleteTopicsRequest r.topic_names: flat(topic_names, most, |t| 1 + steps(*t)))
        }
        Body::DescribeGroups(mut r) => {
            parts!(DescribeGroups DescribeGroupsRequest r.groups: flat(groups, most, |g| 1 + steps(*g)))
        }
        Body::ConsumerGroupDescribe(mut r) => {
            parts!(ConsumerGroupDescribe ConsumerGroupDescribeRequest r.group_ids: flat(group_ids, most, |g| 1 + steps(*g)))
        }
        Body::DeleteGroups(mut r) => {
            parts!(DeleteGroups DeleteGroupsRequest r.groups_names: flat(groups_names, most, |g| 1 + steps(*g)))
        }
        Body::DescribeTransactions(mut r) => {
            parts!(DescribeTransactions DescribeTransactionsRequest r.transactional_ids: flat(transactional_ids, most, |t| 1 + steps(*t)))
        }
        Body::WriteTxnMarkers(mut r) => {
            use write_txn_markers_request::WritableTxnMarker as Marker;
            let one = |mut m: Marker<'static>| {
                let topics = std::mem::take(&mut m.topics);
                let parts = nested(topics, most.saturating_sub(1), |t| t.name, |t| &mut t.partition_indexes, |_| 1);
                let one = move |(i, (n, _, topics))| (n + (i > 0) as u8, Marker { topics, ..m.clone() });
                (0..).zip(parts).map(one)
            };
            let work =
                |m: &Marker| 1 + m.topics.iter().map(|t| 1 + steps(t.name) + t.partition_indexes.len()).sum::<usize>();
            parts!(WriteTxnMarkers WriteTxnMarkersRequest r.markers: pack(markers.into_iter().flat_map(one), most, work))
        }
        Body::LeaveGroup(mut r) => {
            parts!(LeaveGroup LeaveGroupRequest r.members: flat(members, most, |m| {
                1 + steps(m.member_id) + steps(m.group_instance_id) + steps(m.reason)
            }))
        }
        other => vec![(0, 0, other)],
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
        OffsetCommitRequest::KEY => {
            joined!(OffsetCommitResponse, |a, b, n| close_up(&mut a.topics, b.topics, n > 0, |t| &mut t.partitions))
        }
        TxnOffsetCommitRequest::KEY => {
            joined!(TxnOffsetCommitResponse, |a, b, n| close_up(&mut a.topics, b.topics, n > 0, |t| &mut t.partitions))
        }
        OffsetDeleteRequest::KEY => joined!(OffsetDeleteResponse, |a, b, n| {
            worst(&mut a.error_code, b.error_code);
            close_up(&mut a.topics, b.topics, n > 0, |t| &mut t.partitions)
        }),
        AddPartitionsToTxnRequest::KEY => joined!(AddPartitionsToTxnResponse, |a, b, n| {
            let (all, next) = (&mut a.results_by_topic_v3_and_below, b.results_by_topic_v3_and_below);
            close_up(all, next, n > 0, |t| &mut t.results_by_partition)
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
        DescribeTransactionsRequest::KEY => {
            joined!(DescribeTransactionsResponse, |a, b, _n| { a.transaction_states.append(&mut b.transaction_states) })
        }
        WriteTxnMarkersRequest::KEY => joined!(WriteTxnMarkersResponse, |a, b, n| {
            let mut markers = b.markers.into_iter();
            if n > 0
                && let Some(last) = a.markers.last_mut()
                && let Some(first) = markers.next()
            {
                close_up(&mut last.topics, first.topics, n > 1, |t| &mut t.partitions);
            }
            a.markers.extend(markers)
        }),
        LeaveGroupRequest::KEY => joined!(LeaveGroupResponse, |a, b, _n| {
            worst(&mut a.error_code, b.error_code);
            a.members.append(&mut b.members)
        }),
        CreateTopicsRequest::KEY => joined!(CreateTopicsResponse, |a, b, _n| a.topics.append(&mut b.topics)),
        AlterConfigsRequest::KEY => joined!(AlterConfigsResponse, |a, b, _n| a.responses.append(&mut b.responses)),
        IncrementalAlterConfigsRequest::KEY => {
            joined!(IncrementalAlterConfigsResponse, |a, b, _n| a.responses.append(&mut b.responses))
        }
        CreatePartitionsRequest::KEY => {
            joined!(CreatePartitionsResponse, |a, b, _n| a.results.append(&mut b.results))
        }
        DeleteTopicsRequest::KEY => joined!(DeleteTopicsResponse, |a, b, _n| a.responses.append(&mut b.responses)),
        DescribeGroupsRequest::KEY => joined!(DescribeGroupsResponse, |a, b, _n| a.groups.append(&mut b.groups)),
        ConsumerGroupDescribeRequest::KEY => {
            joined!(ConsumerGroupDescribeResponse, |a, b, _n| a.groups.append(&mut b.groups))
        }
        DeleteGroupsRequest::KEY => joined!(DeleteGroupsResponse, |a, b, _n| a.results.append(&mut b.results)),
        _ => unreachable!("no request of this kind is cut"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        buf::Buf,
        protocol::request::{Request, ask},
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

    /// Its lists are three deep, and the cut can go through each of them.
    #[test]
    fn markers_for_many_partitions_are_cut_and_joined() {
        use {write_txn_markers_request::*, write_txn_markers_response as told};
        let topic = |name, n| WritableTxnMarkerTopic { name, partition_indexes: (0..n).collect() };
        let marker =
            |id, topics| WritableTxnMarker { producer_id: id, producer_epoch: 3, topics, ..Default::default() };
        let markers = vec![
            marker(1, vec![topic("a", 25), topic("a", 2), topic("b", 9)]),
            marker(1, vec![topic("b", 9)]),
            marker(2, vec![]),
            marker(3, vec![topic("b", 1)]),
            marker(4, vec![topic("b", 0), topic("c", 30)]),
        ];
        let show = |id: i64, name: &str, parts: Vec<i32>| (id, name.to_string(), parts);
        let expected: Vec<_> = markers
            .iter()
            .map(|m| {
                m.topics.iter().map(|t| show(m.producer_id, t.name, t.partition_indexes.clone())).collect::<Vec<_>>()
            })
            .collect();
        for most in [3, 5, 10, 11, 40, 1000] {
            let mut parts = Vec::new();
            for p in &read(&WriteTxnMarkersRequest { markers: markers.clone() }, 1).pieces(most) {
                let Body::WriteTxnMarkers(r) = p.body() else { panic!() };
                assert!(p.work() <= most && r.markers.iter().all(|m| m.producer_epoch == 3));
                let result = |p: &i32| told::WritableTxnMarkerPartitionResult { partition_index: *p, error_code: 0 };
                let markers = r.markers.iter().map(|m| told::WritableTxnMarkerResult {
                    producer_id: m.producer_id,
                    topics: (m.topics.iter())
                        .map(|t| told::WritableTxnMarkerTopicResult {
                            name: t.name,
                            partitions: t.partition_indexes.iter().map(result).collect(),
                        })
                        .collect(),
                });
                let answer = WriteTxnMarkersResponse { markers: markers.collect() };
                parts.push((p.goes_on, respond(&answer, 1, 5).buf));
            }
            assert!(most > 100 || parts.len() > 1);
            let whole = join(WriteTxnMarkersRequest::KEY, 1, &parts);
            let answer = hear::<WriteTxnMarkersResponse>(&whole[4..], 1).ok().unwrap().1;
            let part =
                |t: &told::WritableTxnMarkerTopicResult<'_>| t.partitions.iter().map(|p| p.partition_index).collect();
            let all: Vec<_> = (answer.markers.iter())
                .map(|m| m.topics.iter().map(|t| show(m.producer_id, t.name, part(t))).collect::<Vec<_>>())
                .collect();
            assert_eq!(all, expected, "in pieces of {most}");
        }
    }

    #[test]
    fn a_long_name_is_work_in_every_piece() {
        use offset_commit_request::*;
        let long = "n".repeat(i16::MAX as usize);
        let topic =
            OffsetCommitRequestTopic { name: &long, partitions: vec![Default::default()], ..Default::default() };
        let whole = OffsetCommitRequest { group_id: &long, topics: vec![topic; 500], ..Default::default() };
        // A piece has 127 steps for the group, and 129 for each topic with its partition.
        let mut pieces: Vec<_> = read(&whole, 8).pieces(1000).iter().map(Request::work).collect();
        assert_eq!((pieces.len(), pieces.pop()), (84, Some(127 + 2 * 129)));
        assert!(pieces.iter().all(|n| *n == 127 + 6 * 129));
        // Nothing is in the list, but whoever asked gets an answer.
        let nobody = read(&LeaveGroupRequest { group_id: &long, ..Default::default() }, 4);
        assert!(nobody.pieces(10).iter().map(Request::work).eq([127]));
    }
}
