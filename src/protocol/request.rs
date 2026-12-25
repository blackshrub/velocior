//! From the bytes of one request to a message the core can work with, and the header of a response.
use super::{batch::Batch, error::Error, messages::*, wire::*};
use std::sync::Arc;

macro_rules! bodies {
    ($($name:ident $request:ident),* $(,)?) => {
        /// Every request the server answers.
        #[derive(Debug)]
        pub enum Body<'a> { $($name($request<'a>)),* }

        fn body<'a>(key: i16, version: i16, r: &mut Reader<'a>) -> Result<Body<'a>, Malformed> {
            match key {
                $(<$request as Message>::KEY => Ok(Body::$name($request::decode(r, version)?)),)*
                _ => Err(Malformed),
            }
        }
    };
}

/// One message holds no text at all, so it borrows nothing. The alias lets the list below treat all the same.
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
    InitProducerId InitProducerIdRequest, DescribeConfigs DescribeConfigsRequest, AlterConfigs AlterConfigsRequest,
    CreatePartitions CreatePartitionsRequest, DeleteGroups DeleteGroupsRequest,
    IncrementalAlterConfigs IncrementalAlterConfigsRequest, OffsetDelete OffsetDeleteRequest,
    DescribeCluster DescribeClusterRequest,
}

/// The bytes of one request, without the length in front. Shared, because records in it are still needed when the request is done.
pub type Frame = Arc<Vec<u8>>;

#[derive(Debug)]
pub struct Request {
    pub key: i16,
    pub version: i16,
    pub correlation: i32,
    client: Option<&'static str>,
    // SAFETY: `body` and `client` point into the buffer of `frame`. That buffer is never changed or moved while an `Arc` to it exists, and this
    // struct holds one. Both are private and only lent out for as long as the request itself is borrowed.
    body: Body<'static>,
    /// For a produce request, what the network thread found out about each batch, in the order of the request.
    pub batches: Vec<Result<Batch, Error>>,
    frame: Frame,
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
        let mut r = Reader::new(bytes);
        let (key, version, correlation) = (r.i16()?, r.i16()?, r.i32()?);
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
        let body = body(key, version, &mut r)?;
        let batches = match &body {
            Body::Produce(p) => {
                p.topic_data.iter().flat_map(|t| &t.partition_data).map(|p| check(&p.records)).collect()
            }
            _ => Vec::new(),
        };
        Ok(Request { key, version, correlation, client, body, batches, frame })
    }

    pub fn body(&self) -> &Body<'_> {
        &self.body
    }

    pub fn client(&self) -> &str {
        self.client.unwrap_or("")
    }

    /// The same bytes, kept alive together with the frame they lie in.
    pub fn keep(&self, bytes: &[u8]) -> Bytes {
        let at = bytes.as_ptr() as usize - self.frame.as_ptr() as usize;
        assert!(at + bytes.len() <= self.frame.len());
        Bytes { frame: self.frame.clone(), at: at as u32, len: bytes.len() as u32 }
    }
}

fn check(records: &Records<'_>) -> Result<Batch, Error> {
    match records {
        Records::Here(b) => Batch::check(b),
        _ => Err(Error::InvalidRecord),
    }
}

/// A part of a buffer that stays alive as long as this does.
#[derive(Debug, Clone)]
pub struct Bytes {
    frame: Frame,
    at: u32,
    len: u32,
}

impl std::ops::Deref for Bytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.frame[self.at as usize..(self.at + self.len) as usize]
    }
}

impl From<Vec<u8>> for Bytes {
    fn from(b: Vec<u8>) -> Self {
        Bytes { at: 0, len: b.len() as u32, frame: Arc::new(b) }
    }
}

/// Writes a whole response with its length and header.
pub fn respond<'a, M: Message<'a>>(message: &M, version: i16, correlation: i32) -> Writer {
    let mut w = Writer::default();
    w.i32(0);
    w.i32(correlation);
    // Clients read the answer to ApiVersions before they know what the server can do, so its header never changed.
    if version >= M::FLEXIBLE && M::KEY != ApiVersionsRequest::KEY {
        w.uvarint(0);
    }
    message.encode(&mut w, version);
    let len = w.buf.len() - 4 + w.gaps.iter().map(|g| g.1).sum::<usize>();
    w.buf[..4].copy_from_slice(&(len as u32).to_be_bytes());
    w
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
    let mut r = Reader::new(bytes);
    let correlation = r.i32()?;
    if version >= M::FLEXIBLE && M::KEY != ApiVersionsRequest::KEY {
        r.skip_tags()?;
    }
    Ok((correlation, M::decode(&mut r, version)?))
}
