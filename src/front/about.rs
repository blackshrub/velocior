//! Requests about the server and its topics. All that they need is in the directory.
use super::{Front, HEAVY, State};
use crate::{
    core::{
        Address, Answer, Ask, Event, Peer, Settings, allowed, api_versions,
        configs::{self, DEFAULT, GIVEN_AT_START, Kind, OF_SERVER, OF_TOPIC, Shown},
        directory::{Directory, Entry, Topic},
    },
    protocol::{
        error::Error,
        messages::*,
        operation,
        request::{Body, Request, respond},
        wire::{Message, Uuid},
    },
};
use std::sync::Arc;

/// A topic, or the name and id of one that is not there.
type Sought = Result<Arc<Topic>, (Box<str>, Uuid, Error)>;

/// The address this client should use for the server. The encrypted port has the same name and a number of its own.
fn address<'a>(settings: &'a Settings, peer: &'a Peer) -> (&'a str, i32) {
    let a = settings.advertised.as_ref().unwrap_or(&peer.reached_at);
    (&a.0, if peer.secure { peer.reached_at.1 } else { a.1 })
}

fn answer<'a, M: Message<'a>>(request: &Request, message: &M) -> Answer {
    Answer::Bytes(respond(message, request.version, request.correlation).buf)
}

/// The topics that a request names. None means all.
fn wanted<'a>(settings: &Settings, request: &'a Request) -> Option<Vec<(&'a str, Uuid)>> {
    let Body::Metadata(r) = request.body() else { unreachable!() };
    let list = r.topics.as_ref().filter(|t| !(t.is_empty() && request.version == 0))?;
    Some(Front::once(settings, list.iter().map(|t| (t.name.unwrap_or(""), t.topic_id))))
}

/// All there are, one after the other, so that nobody who creates a topic has to wait.
fn all(directory: &Directory) -> Vec<Sought> {
    let mut all: Vec<Arc<Topic>> = Vec::new();
    loop {
        let next = directory.after(all.last().map_or("", |t| &t.name), 1000);
        if next.is_empty() {
            return all.into_iter().map(Ok).collect();
        }
        all.extend(next);
    }
}

impl Front {
    pub(super) fn about(&mut self, from: Address, peer: &Arc<Peer>, request: Request) -> State {
        let (settings, directory, peer) = (self.settings.clone(), self.directory.clone(), peer.clone());
        let (heavy, now) = (request.work() > HEAVY * self.piece, self.now.wall);
        self.write(from, heavy, move || match request.body() {
            Body::DescribeCluster(r) => {
                answer(&request, &describe_cluster(&settings, &peer, &settings.cluster.to_string(), &r.0))
            }
            Body::DescribeQuorum(r) => answer(&request, &describe_quorum(&settings, &peer, directory.safe(), now, r)),
            Body::FindCoordinator(r) => answer(&request, &find_coordinator(&settings, &peer, r)),
            Body::DescribeConfigs(r) => describe_configs(&settings, &directory, &request, r),
            _ => answer(&request, &api_versions(0)),
        })
    }

    /// `create`: topics that are not there may still have to be created.
    pub(super) fn metadata(&mut self, from: Address, peer: &Arc<Peer>, request: Request, create: bool) -> State {
        let Body::Metadata(r) = request.body() else { unreachable!() };
        let (heavy, topics) = (request.work() > HEAVY * self.piece, &mut self.topics);
        if create && self.settings.auto_create && (request.version < 4 || r.allow_auto_topic_creation) {
            let missing = |t: &(&str, Uuid)| t.1 == Uuid::ZERO && allowed(t.0) && topics.find(t.0, t.1).is_err();
            let named = wanted(&self.settings, &request).into_iter().flatten();
            let missing: Vec<Box<str>> = named.filter(missing).map(|t| t.0.into()).collect();
            if !missing.is_empty() {
                // To create one is much more work than to find it.
                for part in missing.chunks((self.piece / 40).max(1)) {
                    self.events.push(Event::Ask(from, Ask::Make(part.to_vec())));
                }
                return State::Topics(peer.clone(), request, missing.len());
            }
        }
        // Whoever asks for few topics may still ask for many partitions, and these are found quickly here.
        let found = wanted(&self.settings, &request).filter(|_| !heavy);
        let found = found.map(|list| sought(list, |name, id| topics.find(name, id).cloned()));
        let work = match &found {
            Some(list) => list.iter().map(|t| 1 + t.as_ref().map_or(0, |t| t.count() as usize)).sum(),
            None if heavy => request.work(),
            None => self.directory.count(),
        };
        let (settings, directory, peer) = (self.settings.clone(), self.directory.clone(), peer.clone());
        self.write(from, work > HEAVY * self.piece, move || {
            let found = found.unwrap_or_else(|| match wanted(&settings, &request) {
                Some(list) => sought(list, |name, id| directory.find(name, id)),
                None => all(&directory),
            });
            answer(&request, &describe(&settings, &peer, &settings.cluster.to_string(), &request, &found))
        })
    }
}

fn sought(list: Vec<(&str, Uuid)>, mut find: impl FnMut(&str, Uuid) -> Result<Arc<Topic>, Error>) -> Vec<Sought> {
    list.into_iter().map(|(name, id)| find(name, id).map_err(|e| (name.into(), id, e))).collect()
}

fn describe<'a>(
    settings: &'a Settings,
    peer: &'a Peer,
    cluster_id: &'a str,
    request: &Request,
    topics: &'a [Sought],
) -> MetadataResponse<'a> {
    use metadata_response::*;
    let Body::Metadata(r) = request.body() else { unreachable!() };
    let (on_topic, on_cluster) = (r.include_topic_authorized_operations, r.include_cluster_authorized_operations);
    let node = settings.node;
    let one = |partition_index| MetadataResponsePartition {
        partition_index,
        leader_id: node,
        leader_epoch: 0,
        replica_nodes: vec![node],
        isr_nodes: vec![node],
        ..Default::default()
    };
    let topics = topics.iter().map(|t| match t {
        Ok(t) => MetadataResponseTopic {
            name: Some(&t.name),
            topic_id: t.id,
            partitions: (0..t.count() as i32).map(one).collect(),
            topic_authorized_operations: operation::allowed(on_topic, operation::TOPIC),
            ..Default::default()
        },
        Err((name, topic_id, e)) => {
            let named = *topic_id == Uuid::ZERO;
            let error = if named && !allowed(name) { Error::InvalidTopic } else { *e };
            MetadataResponseTopic {
                error_code: error.code(),
                name: named.then_some(name),
                topic_id: *topic_id,
                ..Default::default()
            }
        }
    });
    let (host, port) = address(settings, peer);
    MetadataResponse {
        brokers: vec![MetadataResponseBroker { node_id: node, host, port, rack: None }],
        cluster_id: Some(cluster_id),
        controller_id: node,
        topics: topics.collect(),
        cluster_authorized_operations: operation::allowed(on_cluster, operation::CLUSTER),
        ..Default::default()
    }
}

fn describe_cluster<'a>(
    settings: &'a Settings,
    peer: &'a Peer,
    cluster_id: &'a str,
    r: &DescribeClusterRequest,
) -> DescribeClusterResponse<'a> {
    use describe_cluster_response::*;
    let asked = r.include_cluster_authorized_operations;
    let (host, port) = address(settings, peer);
    DescribeClusterResponse {
        cluster_id,
        controller_id: settings.node,
        brokers: vec![DescribeClusterBroker { broker_id: settings.node, host, port, ..Default::default() }],
        cluster_authorized_operations: operation::allowed(asked, operation::CLUSTER),
        ..Default::default()
    }
}

/// Where Kafka keeps what its controllers have decided. Nobody can read it here: that is a part of the journal.
const DECISIONS: &str = "__cluster_metadata";

/// Who decides about topics and settings: this server, which needs no other vote. `safe` changes are on disk.
///
/// The count is the one of this run: it begins again at a restart, until the position that storage format 2 gives every entry replaces it.
fn describe_quorum<'a>(
    settings: &'a Settings,
    peer: &'a Peer,
    safe: u64,
    now: i64,
    r: &DescribeQuorumRequest<'a>,
) -> DescribeQuorumResponse<'a> {
    use describe_quorum_response::*;
    let (node, (host, port), end) = (settings.node, address(settings, peer), safe as i64);
    let its_only = |t: &describe_quorum_request::TopicData| {
        t.topic_name == DECISIONS && t.partitions.len() == 1 && t.partitions[0].partition_index == 0
    };
    // Kafka refuses all when anything else is named, also beside the right one.
    let right = r.topics.len() == 1 && its_only(&r.topics[0]);
    let voter = ReplicaState {
        replica_id: node,
        log_end_offset: end,
        last_fetch_timestamp: now,
        last_caught_up_timestamp: now,
        ..Default::default()
    };
    let one = |p: &describe_quorum_request::PartitionData| match right {
        true => PartitionData {
            leader_id: node,
            high_watermark: end,
            current_voters: vec![voter.clone()],
            ..Default::default()
        },
        false => PartitionData {
            partition_index: p.partition_index,
            error_code: Error::UnknownTopicOrPartition.code(),
            ..Default::default()
        },
    };
    let all = |t: &describe_quorum_request::TopicData<'a>| TopicData {
        topic_name: t.topic_name,
        partitions: t.partitions.iter().map(one).collect(),
    };
    let controller = || Listener { name: "CONTROLLER", host, port: port as u16 };
    DescribeQuorumResponse {
        topics: r.topics.iter().map(all).collect(),
        nodes: right.then(|| Node { node_id: node, listeners: vec![controller()] }).into_iter().collect(),
        ..Default::default()
    }
}

/// One server is the coordinator of every group.
fn find_coordinator<'a>(
    settings: &'a Settings,
    peer: &'a Peer,
    r: &FindCoordinatorRequest<'a>,
) -> FindCoordinatorResponse<'a> {
    use find_coordinator_response::*;
    let ((host, port), node_id) = (address(settings, peer), settings.node);
    let one = |key| Coordinator { key, node_id, host, port, ..Default::default() };
    let coordinators = Front::once(settings, r.coordinator_keys.iter().copied()).into_iter().map(one).collect();
    FindCoordinatorResponse { node_id, host, port, coordinators, ..Default::default() }
}

fn describe_configs(
    settings: &Settings,
    directory: &Directory,
    request: &Request,
    r: &DescribeConfigsRequest<'_>,
) -> Answer {
    use describe_configs_response::*;
    let (node, partitions) = (settings.node.to_string(), settings.partitions.to_string());
    let one = |name, value, kind, about| Shown { name, value, source: GIVEN_AT_START, kind, about, default: None };
    let auto_create = if settings.auto_create { "true" } else { "false" };
    let server = [
        one("node.id", &node[..], Kind::Int(0), "The number of this server."),
        one("num.partitions", &partitions, Kind::Int(1), "How many partitions a topic gets if nobody says."),
        one(
            "auto.create.topics.enable",
            auto_create,
            Kind::Bool,
            "Whether a topic is created when somebody asks for it.",
        ),
        one("delete.topic.enable", "true", Kind::Bool, "Topics can be deleted."),
        one("default.replication.factor", "1", Kind::Int(1), "One server keeps one copy."),
        one("min.insync.replicas", "1", Kind::Int(1), "One server keeps one copy."),
    ];
    let resources = r.resources.iter().map(|x| (x.resource_type, x.resource_name, x.configuration_keys.as_deref()));
    let resources = Front::once(settings, resources);
    let entry = |x: &(i8, &str, _)| (x.0 == OF_TOPIC).then(|| directory.entry(x.1, Uuid::ZERO));
    let topics: Vec<Option<Result<Entry, Error>>> = resources.iter().map(entry).collect();
    let found = resources.iter().zip(&topics).map(|(x, topic)| match (x.0, topic) {
        (_, Some(Ok((_, set)))) => Ok(configs::of_topic(set)),
        (_, Some(Err(e))) => Err((*e, e.text().to_string())),
        (OF_SERVER, _) if x.1.is_empty() || x.1 == node => Ok(server.to_vec()),
        (OF_SERVER, _) => Err((Error::InvalidRequest, format!("There is no server {}.", x.1))),
        (n, _) => Err((Error::InvalidRequest, format!("Nothing of type {n} has settings here."))),
    });
    let found: Vec<_> = found.collect();
    let results = resources.iter().zip(&found).map(|((resource_type, resource_name, keys), found)| {
        let wanted = |s: &&Shown<'_>| keys.is_none_or(|k| k.contains(&s.name));
        let base = DescribeConfigsResult { resource_type: *resource_type, resource_name, ..Default::default() };
        match found {
            Err((e, text)) => DescribeConfigsResult { error_code: e.code(), error_message: Some(text), ..base },
            Ok(all) => {
                DescribeConfigsResult { configs: all.iter().filter(wanted).map(|s| shown(s, r)).collect(), ..base }
            }
        }
    });
    answer(request, &DescribeConfigsResponse { results: results.collect(), ..Default::default() })
}

fn shown<'a>(
    s: &'a Shown<'_>,
    r: &DescribeConfigsRequest<'_>,
) -> describe_configs_response::DescribeConfigsResourceResult<'a> {
    use describe_configs_response::*;
    let own = (s.source != DEFAULT).then_some((s.value, s.source));
    let all = own.into_iter().chain(s.default.map(|d| (d, DEFAULT))).filter(|_| r.include_synonyms);
    let synonym = |(v, source)| DescribeConfigsSynonym { name: s.name, value: Some(v), source };
    DescribeConfigsResourceResult {
        name: s.name,
        value: Some(s.value),
        read_only: s.source == GIVEN_AT_START,
        config_source: s.source,
        config_type: s.kind.code(),
        documentation: r.include_documentation.then_some(s.about),
        synonyms: all.map(synonym).collect(),
        ..Default::default()
    }
}
