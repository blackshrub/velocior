//! From the bytes of one request to a message the core can work with, and the header of a response.
use super::{
    batch::{self, Batch},
    error::Error,
    messages::*,
    pieces,
    wire::*,
};
use crate::buf::{Buf, Bytes};
use std::sync::Arc;

macro_rules! bodies {
    ($($name:ident $request:ident),* $(,)?) => {
        /// Every request the server answers.
        #[derive(Debug)]
        pub enum Body<'a> { $($name($request<'a>)),* }

        /// Whether the server answers requests of this kind. It announces no others.
        pub fn answered(key: i16) -> bool {
            matches!(key, $(<$request as Message>::KEY)|*)
        }

        fn body<'a>(key: i16, version: i16, r: &mut Reader<'a>) -> Result<Body<'a>, Malformed> {
            match key {
                $(<$request as Message>::KEY => Ok(Body::$name($request::decode(r, version)?)),)*
                _ => Err(Malformed),
            }
        }
    };
}

/// Messages with no text borrow nothing. These aliases let the list below treat them all the same.
type ListConfigResourcesRequest<'a> = Plain<'a, list_config_resources_request::ListConfigResourcesRequest>;
type DescribeClusterRequest<'a> = Plain<'a, describe_cluster_request::DescribeClusterRequest>;

/// A message that borrows nothing.
#[derive(Debug)]
pub struct Plain<'a, M>(pub M, std::marker::PhantomData<&'a ()>);

impl<'a, M: Message<'a>> Message<'a> for Plain<'a, M> {
    const KEY: i16 = M::KEY;
    const VERSIONS: (i16, i16) = M::VERSIONS;
    const FLEXIBLE: i16 = M::FLEXIBLE;
    const REQUEST: bool = M::REQUEST;

    fn decode(r: &mut Reader<'a>, v: i16) -> Result<Self, Malformed> {
        Ok(Plain(M::decode(r, v)?, std::marker::PhantomData))
    }

    fn encode(&self, w: &mut Writer, v: i16) {
        self.0.encode(w, v)
    }
}

bodies! {
    Produce ProduceRequest, Fetch FetchRequest, ListOffsets ListOffsetsRequest, Metadata MetadataRequest,
    OffsetCommit OffsetCommitRequest, OffsetFetch OffsetFetchRequest, FindCoordinator FindCoordinatorRequest,
    JoinGroup JoinGroupRequest, Heartbeat HeartbeatRequest, LeaveGroup LeaveGroupRequest, SyncGroup SyncGroupRequest,
    DescribeGroups DescribeGroupsRequest, ListGroups ListGroupsRequest, ApiVersions ApiVersionsRequest,
    CreateTopics CreateTopicsRequest, DeleteTopics DeleteTopicsRequest, DeleteRecords DeleteRecordsRequest,
    InitProducerId InitProducerIdRequest, AddPartitionsToTxn AddPartitionsToTxnRequest, EndTxn EndTxnRequest,
    AddOffsetsToTxn AddOffsetsToTxnRequest, TxnOffsetCommit TxnOffsetCommitRequest,
    WriteTxnMarkers WriteTxnMarkersRequest, DescribeProducers DescribeProducersRequest,
    DescribeTransactions DescribeTransactionsRequest, ListTransactions ListTransactionsRequest,
    DescribeConfigs DescribeConfigsRequest, AlterConfigs AlterConfigsRequest,
    CreatePartitions CreatePartitionsRequest, DeleteGroups DeleteGroupsRequest,
    IncrementalAlterConfigs IncrementalAlterConfigsRequest, OffsetDelete OffsetDeleteRequest,
    ListConfigResources ListConfigResourcesRequest,
    DescribeQuorum DescribeQuorumRequest, DescribeCluster DescribeClusterRequest,
    ConsumerGroupHeartbeat ConsumerGroupHeartbeatRequest, ConsumerGroupDescribe ConsumerGroupDescribeRequest,
    DescribeAcls DescribeAclsRequest, CreateAcls CreateAclsRequest, DeleteAcls DeleteAclsRequest,
    DescribeClientQuotas DescribeClientQuotasRequest, AlterClientQuotas AlterClientQuotasRequest,
    DescribeUserScramCredentials DescribeUserScramCredentialsRequest,
    SaslHandshake SaslHandshakeRequest, SaslAuthenticate SaslAuthenticateRequest,
}

/// The bytes of one request, without the length in front. Shared, because records in it are still needed when the request is done.
pub type Frame = Arc<Buf>;

/// What a helper has found out about a batch before its turn.
#[derive(Debug, Default)]
struct Checked {
    sound: Option<Result<(), Error>>,
    /// The records without a key, if somebody has looked for them.
    bare: Option<Vec<i32>>,
}

#[derive(Debug)]
pub struct Request {
    pub key: i16,
    pub version: i16,
    pub correlation: i32,
    client: Option<&'static str>,
    // SAFETY: `body` and `client` point into the buffer of `frame`. That buffer is never moved while an `Arc` to it exists, and this struct holds
    // one. Where they point to it is not changed either: that happens only to records, and those are in `records`. All of it is private and only
    // lent out for as long as the request itself is borrowed.
    body: Body<'static>,
    /// The records of a produce request in its order, and what somebody who checked them already has found. They are not in the body any more,
    /// and leave this list too when it is their turn: the first offset of a batch is filled in later, right where it lies, and that may happen
    /// while the request is still in use.
    records: std::vec::IntoIter<(Records<'static>, Checked)>,
    frame: Frame,
    size: usize,
    work: usize,
    /// The part of the work that every piece has again: the length of the names that are not in a list, such as the group.
    again: usize,
    /// For a piece of a larger request: how far it goes on with the piece before. See `pieces`.
    pub goes_on: u8,
}

/// The largest request that brings no records. Naming 200,000 partitions takes a third of that.
pub const SMALL: usize = 16 << 20;

/// Whether requests of this kind can start before others of it that came first are answered. The answer is never longer than the request.
pub fn overlaps(key: i16) -> bool {
    matches!(key, ProduceRequest::KEY | OffsetCommitRequest::KEY | HeartbeatRequest::KEY)
}

/// Why a request cannot be read.
#[derive(Debug, PartialEq)]
pub enum Refused {
    /// Close the connection, as Kafka does.
    Malformed,
    /// Answer with the versions the server supports.
    Versions { correlation: i32 },
}

impl From<Malformed> for Refused {
    fn from(_: Malformed) -> Self {
        Refused::Malformed
    }
}

impl Request {
    pub fn read(frame: Frame) -> Result<Request, Refused> {
        // SAFETY: see the field `body`.
        let bytes: &'static [u8] = unsafe { std::slice::from_raw_parts(frame.as_ptr(), frame.len()) };
        let mut r = Reader::limited(bytes);
        let (key, version, correlation) = (r.i16()?, r.i16()?, r.i32()?);
        if key != ProduceRequest::KEY && bytes.len() > SMALL {
            return Err(Refused::Malformed);
        }
        let client = r.maybe_str(false)?;
        let api = APIS.iter().find(|a| a.0 == key).ok_or(Refused::Malformed)?;
        if version < api.2 || version > api.3 {
            return Err(if key == ApiVersionsRequest::KEY {
                Refused::Versions { correlation }
            } else {
                Refused::Malformed
            });
        }
        if version >= api.4 {
            r.skip_tags()?;
        }
        let mut body = body(key, version, &mut r)?;
        let records = match &mut body {
            Body::Produce(p) => {
                // Exactly as long as needed: a list that grows takes more memory than is counted below.
                let mut all = Vec::with_capacity(p.topic_data.iter().map(|t| t.partition_data.len()).sum());
                let each = p.topic_data.iter_mut().flat_map(|t| &mut t.partition_data);
                all.extend(each.map(|p| (std::mem::replace(&mut p.records, Records::Null), Checked::default())));
                all
            }
            _ => Vec::new(),
        };
        let size = frame.len() + r.taken + size_of_val(&records[..]);
        let again = r.alone;
        let work = again + pieces::work(&body, r.entries() + r.listed);
        let records = records.into_iter();
        Ok(Request { key, version, correlation, client, body, records, frame, size, work, again, goes_on: 0 })
    }

    pub fn body(&self) -> &Body<'_> {
        &self.body
    }

    /// Whether it is worth nothing if its sender does not hear the answer. A member that joins a group unheard would only be in the way there.
    pub fn is_only_for_sender(&self) -> bool {
        use Body::*;
        let reads = matches!(self.body, Fetch(_) | ListOffsets(_) | OffsetFetch(_) | Metadata(_) | FindCoordinator(_));
        let describes = matches!(
            self.body,
            DescribeGroups(_)
                | ConsumerGroupDescribe(_)
                | ListConfigResources(_)
                | DescribeConfigs(_)
                | DescribeCluster(_)
                | ListGroups(_)
                | DescribeQuorum(_)
                | DescribeUserScramCredentials(_)
                | DescribeProducers(_)
                | DescribeTransactions(_)
                | ListTransactions(_)
        );
        reads
            || describes
            || matches!(
                self.body,
                JoinGroup(_)
                    | Heartbeat(_)
                    | InitProducerId(_)
                    | AddPartitionsToTxn(_)
                    | AddOffsetsToTxn(_)
                    | ApiVersions(_)
            )
    }

    /// What it says, and those of its batches that nobody has taken yet.
    pub fn batches(&mut self) -> (&Body<'_>, Batches<'_>) {
        (&self.body, Batches { records: &mut self.records, frame: &self.frame })
    }

    pub fn frame(&self) -> &Frame {
        &self.frame
    }

    /// So many batches are left.
    pub fn untaken(&self) -> usize {
        self.records.len()
    }

    /// Whether it takes a while to find the keys of a batch in it. `compact` knows for each topic whether it needs them.
    pub fn has_long_keys(&self, mut compact: impl FnMut(&str, Uuid) -> bool) -> bool {
        const LONG: usize = 16 << 10;
        let Body::Produce(r) = &self.body else { return false };
        let mut records = self.records.as_slice().iter();
        r.topic_data.iter().any(|t| {
            let mut all = records.by_ref().take(t.partition_data.len());
            let long = all.any(|(b, _)| matches!(b, Records::Here(b) if b.len() > LONG || Batch::head(b).is_some_and(|b| b.compressed())));
            all.for_each(drop);
            long && compact(t.name, t.topic_id)
        })
    }

    /// Checks those batches that take a while, and finds the keys where a topic needs them.
    pub fn check_long(&mut self, mut compact: impl FnMut(&str, Uuid) -> bool) {
        const LONG: usize = 64 << 10;
        let Body::Produce(r) = &self.body else { return };
        let mut records = self.records.as_mut_slice().iter_mut();
        let mut room = batch::NAMED;
        for t in &r.topic_data {
            let keys = compact(t.name, t.topic_id);
            for (records, checked) in records.by_ref().take(t.partition_data.len()) {
                let Records::Here(b) = records else { continue };
                if keys || b.len() > LONG {
                    let sound = Batch::sound(b).and_then(|_| keys.then(|| batch::bare(b, room)).transpose());
                    room -= sound.as_ref().map_or(0, |bare| bare.as_ref().map_or(0, Vec::len));
                    *checked = Checked {
                        sound: Some(sound.as_ref().map(|_| ()).map_err(|e| *e)),
                        bare: sound.unwrap_or(None),
                    };
                }
            }
        }
    }

    /// Its length in bytes.
    #[allow(clippy::len_without_is_empty)]
    pub fn len(&self) -> usize {
        self.frame.len()
    }

    /// The memory it takes, with everything that was made of its bytes.
    pub fn size(&self) -> usize {
        self.size
    }

    /// How much work it is, in steps of about a quarter of a microsecond.
    pub fn work(&self) -> usize {
        self.work
    }

    /// Cuts a request that is more work than `most` into several.
    pub fn pieces(self, most: usize) -> Vec<Request> {
        if self.work <= most {
            return vec![self];
        }
        let Request { key, version, correlation, client, body, frame, size, work, again, .. } = self;
        let bodies = pieces::cut(body, most.saturating_sub(again));
        let all = bodies.len();
        debug_assert!(all == 1 || again + bodies.iter().map(|b| b.1).sum::<usize>() >= work, "pieces that hide work");
        let one = |(goes_on, part, body)| {
            let (frame, size, work) = (frame.clone(), size / all, if all > 1 { again + part } else { work });
            let records = Vec::new().into_iter();
            Request { key, version, correlation, client, body, records, frame, size, work, again, goes_on }
        };
        bodies.into_iter().map(one).collect()
    }

    pub fn client(&self) -> &str {
        self.client.unwrap_or("")
    }

    /// The same bytes, kept alive together with the frame they lie in.
    pub fn keep(&self, bytes: &[u8]) -> Bytes {
        part_of(&self.frame, bytes)
    }
}

fn part_of(frame: &Frame, bytes: &[u8]) -> Bytes {
    Bytes::new(frame, bytes.as_ptr() as usize - frame.as_ptr() as usize, bytes.len())
}

/// The batches of a request, one for each partition. Each is checked when it is its turn.
pub struct Batches<'a> {
    records: &'a mut std::vec::IntoIter<(Records<'static>, Checked)>,
    frame: &'a Frame,
}

impl Iterator for Batches<'_> {
    /// Also the records without a key, if somebody has looked for them.
    type Item = Result<(Batch, Bytes, Option<Vec<i32>>), Error>;

    fn next(&mut self) -> Option<Self::Item> {
        let (records, checked) = self.records.next()?;
        let Records::Here(b) = records else { return Some(Err(Error::InvalidRecord)) };
        let batch = match checked.sound {
            None => Batch::sound(b),
            Some(result) => result.and_then(|_| Batch::read(b).ok_or(Error::InvalidRecord)),
        };
        Some(batch.map(|batch| (batch, part_of(self.frame, b), checked.bare)))
    }
}

/// Writes a whole response with its length and header.
pub fn respond<'a, M: Message<'a>>(message: &M, version: i16, correlation: i32) -> Writer {
    respond_with::<M>(version, correlation, |w| message.encode(w, version))
}

pub(crate) fn respond_with<'a, M: Message<'a>>(
    version: i16,
    correlation: i32,
    encode: impl FnOnce(&mut Writer),
) -> Writer {
    // Enough for nearly every answer without records, so that it does not grow in many small steps.
    let mut w = Writer { buf: Vec::with_capacity(256), gaps: Vec::new() };
    w.i32(0);
    w.i32(correlation);
    // Clients read the answer to ApiVersions before they know what the server can do, so its header never changed.
    if version >= M::FLEXIBLE && M::KEY != ApiVersionsRequest::KEY {
        w.uvarint(0);
    }
    encode(&mut w);
    let len = w.buf.len() - 4 + w.gaps.iter().map(|g| g.1).sum::<usize>();
    w.buf[..4].copy_from_slice(&(len as u32).to_be_bytes());
    w
}

/// The name that a client gives itself in a request, as far as it can be read.
pub fn client_of(frame: &Frame) -> &str {
    Reader::limited(&frame[8..]).maybe_str(false).ok().flatten().unwrap_or("")
}

/// Writes into an answer that the client has to wait for so many milliseconds until it asks again. Nothing happens if this kind of answer has no
/// place for that.
pub fn tell_wait(answer: &mut [u8], key: i16, version: i16, wait: i32) {
    let since = match key {
        SaslHandshakeRequest::KEY | SaslAuthenticateRequest::KEY | DescribeQuorumRequest::KEY => return,
        WriteTxnMarkersRequest::KEY => return,
        // It stands behind the list, and nobody asks this twice.
        ApiVersionsRequest::KEY => return,
        MetadataRequest::KEY | OffsetCommitRequest::KEY | OffsetFetchRequest::KEY => 3,
        ListOffsetsRequest::KEY | JoinGroupRequest::KEY => 2,
        FindCoordinatorRequest::KEY..=ListGroupsRequest::KEY => 1,
        _ => 0,
    };
    let Some(api) = APIS.iter().find(|a| a.0 == key).filter(|_| version >= since) else { return };
    let flexible = (version >= api.4) as usize;
    // The length, the number of the request and perhaps an empty list of tags come first.
    let at = match key {
        ProduceRequest::KEY => answer.len() - 4 - flexible,
        OffsetDeleteRequest::KEY => 10 + flexible,
        _ => 8 + flexible,
    };
    answer[at..at + 4].copy_from_slice(&wait.to_be_bytes());
}

/// Writes a whole request with its length and header, as a client does.
pub fn ask<'a, M: Message<'a>>(message: &M, version: i16, correlation: i32, client: &str) -> Vec<u8> {
    let mut w = Writer::default();
    w.i32(0);
    w.i16(M::KEY);
    w.i16(version);
    w.i32(correlation);
    w.maybe_str(Some(client), false);
    if version >= M::FLEXIBLE {
        w.uvarint(0);
    }
    message.encode(&mut w, version);
    let len = w.buf.len() as u32 - 4;
    w.buf[..4].copy_from_slice(&len.to_be_bytes());
    w.buf
}

/// Reads a response as a client does, without the length in front.
pub fn hear<'a, M: Message<'a>>(bytes: &'a [u8], version: i16) -> Result<(i32, M), Malformed> {
    let mut r = Reader::limited(bytes);
    let correlation = r.i32()?;
    if version >= M::FLEXIBLE && M::KEY != ApiVersionsRequest::KEY {
        r.skip_tags()?;
    }
    Ok((correlation, M::decode(&mut r, version)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key_of<'a, M: Message<'a>>(_: &M) -> i16 {
        M::KEY
    }

    /// Every kind of answer, in every version that this server gives: the wait is where the client reads it, and nothing else changes.
    #[test]
    fn a_wait_is_told_in_every_answer() {
        const WAIT: i32 = 0x0102_0304;
        // They have no place for it, or it is hard to find and not worth it. A fetch is written with the wait.
        let mut keys = vec![17, 18, 27, 36, 55, 1];
        macro_rules! check {
            ($($kind:ident $($list:ident)?),* $(,)?) => {$({
                let key = key_of(&$kind::default());
                let (_, _, first, last, _) = *APIS.iter().find(|a| a.0 == key).unwrap();
                for version in first..=last {
                    let answer = |wait| {
                        let m = $kind { throttle_time_ms: wait, $($list: vec![Default::default(); 3],)? ..Default::default() };
                        respond(&m, version, 7).buf
                    };
                    let mut told = answer(0);
                    tell_wait(&mut told, key, version, WAIT);
                    assert_eq!(told, answer(WAIT), "{} {version}", stringify!($kind));
                }
                keys.push(key);
            })*};
        }
        check!(
            ProduceResponse responses, ListOffsetsResponse, MetadataResponse, OffsetCommitResponse, OffsetFetchResponse,
            FindCoordinatorResponse, JoinGroupResponse, HeartbeatResponse, LeaveGroupResponse, SyncGroupResponse,
            DescribeGroupsResponse, ListGroupsResponse, CreateTopicsResponse, DeleteTopicsResponse, DeleteRecordsResponse,
            InitProducerIdResponse, AddPartitionsToTxnResponse, AddOffsetsToTxnResponse, EndTxnResponse, TxnOffsetCommitResponse,
            DescribeAclsResponse, CreateAclsResponse, DeleteAclsResponse, DescribeConfigsResponse,
            ListConfigResourcesResponse, AlterConfigsResponse, CreatePartitionsResponse, DeleteGroupsResponse, IncrementalAlterConfigsResponse,
            OffsetDeleteResponse, DescribeClientQuotasResponse, AlterClientQuotasResponse, DescribeClusterResponse,
            ConsumerGroupHeartbeatResponse, ConsumerGroupDescribeResponse, DescribeUserScramCredentialsResponse,
            DescribeProducersResponse, DescribeTransactionsResponse, ListTransactionsResponse,
        );
        keys.sort();
        let mut offered: Vec<i16> = APIS.iter().map(|a| a.0).collect();
        offered.sort();
        assert_eq!(keys, offered, "is there a new kind of answer? Then tell_wait has to know where its wait is");
        for key in [17, 18, 27, 36, 55] {
            let mut bytes = vec![5; 40];
            tell_wait(&mut bytes, key, 0, WAIT);
            assert_eq!(bytes, [5; 40]);
        }
    }

    #[test]
    fn the_name_of_a_client_is_in_front() {
        let name = |bytes: &[u8]| {
            let mut frame = Buf::new(bytes.len());
            frame.copy_from_slice(bytes);
            client_of(&Arc::new(frame)).to_string()
        };
        let whole = &ask(&MetadataRequest::default(), 1, 7, "application")[4..];
        assert_eq!(name(whole), "application");
        // Nothing, no name, a name that is not there, and one that is not text.
        assert_eq!(name(&whole[..8]), "");
        assert_eq!(name(&[&whole[..8], &[255, 255]].concat()), "");
        assert_eq!(name(&[&whole[..8], &[0, 9, 65]].concat()), "");
        assert_eq!(name(&[&whole[..8], &[0, 1, 200]].concat()), "");
    }
}
