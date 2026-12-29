//! Requests about the server and its topics. All that they need is in the directory.
use super::{Front, HEAVY, Permit, State, users::Users};
use crate::{
    core::{
        Address, Answer, Ask, Event, Peer, Settings,
        access::{self, Action},
        allowed, api_versions,
        configs::{self, DEFAULT, GIVEN_AT_START, Kind, OF_SERVER, OF_TOPIC, Shown},
        directory::{Directory, Entry, Topic},
        group_settings::{self, OF_GROUP},
        pass::{CLUSTER, Pass},
    },
    protocol::{
        GROUP_METADATA, INTERNAL,
        error::Error,
        messages::*,
        request::{Body, Request, respond, respond_with},
        wire::{Message, Uuid},
    },
};
use std::{collections::HashMap, sync::Arc};

/// A topic, or the name and id of one that is not there.
type Sought = Result<Arc<Topic>, (Box<str>, Uuid, Error)>;

/// The address this client should use for the server. The encrypted port has the same name and a number of its own.
fn address<'a>(settings: &'a Settings, peer: &'a Peer) -> (&'a str, i32) {
    let a = settings.advertised.as_ref().unwrap_or(&peer.reached_at);
    (&a.0, if peer.secure { peer.reached_at.1 } else { a.1 })
}

pub(super) fn answer<'a, M: Message<'a>>(request: &Request, message: &M) -> Answer {
    Answer::Bytes(respond(message, request.version, request.correlation).buf)
}

/// The topics that a request names. None means all.
fn wanted<'a>(settings: &Settings, request: &'a Request) -> Option<Vec<(&'a str, Uuid)>> {
    let Body::Metadata(r) = request.body() else { unreachable!() };
    let list = r.topics.as_ref().filter(|t| !(t.is_empty() && request.version == 0))?;
    Some(Front::once(settings, list.iter().map(|t| (t.name.unwrap_or(""), t.topic_id))))
}

/// All that the client may see, collected in steps, so that nobody who creates a topic has to wait.
fn all(directory: &Directory, pass: Pass<'_>) -> Vec<Sought> {
    let mut all: Vec<Arc<Topic>> = Vec::new();
    loop {
        let next = directory.after(all.last().map_or("", |t| &t.name), 1000);
        if next.is_empty() {
            all.retain(|t| pass.topic(Action::Describe, &t.name).is_ok());
            return all.into_iter().map(Ok).collect();
        }
        all.extend(next);
    }
}

pub(super) fn versions(directory: &Directory, settings: &Settings, error: i16) -> ApiVersionsResponse<'static> {
    let mut versions = api_versions(error);
    let set = directory.group_settings.read().unwrap();
    // Kafka has accepted this version but not released it. Whoever has not asked for it gets nothing that could still change.
    if !set.two_phase(&settings.group_config) {
        let init = versions.api_keys.iter_mut().find(|a| a.api_key == InitProducerIdRequest::KEY);
        init.unwrap().max_version = 5;
    }
    if !set.enabled(&settings.group_config) {
        versions.api_keys.retain(|a| !matches!(a.api_key, 68 | 69));
        versions.supported_features.retain(|f| f.name != "group.version");
        versions.finalized_features.retain(|f| f.name != "group.version");
    }
    versions
}

impl Front {
    /// Kafka publishes the group's internal topic on the first authorized lookup. One coordinator owns all groups.
    /// The offsets themselves are journal changes, accessed with OffsetCommit and OffsetFetch.
    pub(super) fn coordinator(&mut self, from: Address, peer: &Arc<Peer>, request: Request) -> State {
        let Body::FindCoordinator(r) = request.body() else { unreachable!() };
        if r.key_type == GROUP && self.topics.find(GROUP_METADATA, Uuid::ZERO).is_err() {
            if self.share > 0 && request.work() > HEAVY * self.piece {
                self.slow.push(super::Slow::Request(from, peer.clone(), request.frame().clone()));
                return State::Away;
            }
            let permit = self.permit(peer);
            let allowed = |key: &str| permit.pass().group(Action::Describe, key).is_ok();
            let authorized =
                if request.version < 4 { allowed(r.key) } else { r.coordinator_keys.iter().any(|k| allowed(k)) };
            if authorized {
                self.events.push(Event::Ask(from, Ask::Make(vec![GROUP_METADATA.into()], 1)));
                return State::Topics(peer.clone(), request, 1);
            }
        }
        self.about(from, peer, request)
    }

    pub(super) fn about(&mut self, from: Address, peer: &Arc<Peer>, request: Request) -> State {
        let (settings, directory, permit) = (self.settings.clone(), self.directory.clone(), self.permit(peer));
        let users =
            matches!(request.body(), Body::DescribeUserScramCredentials(_)).then_some(self.users.as_ref()).flatten();
        let users = users.map(|u| u.lock().unwrap().clone());
        let more = users.as_ref().map_or(0, |u| u.count());
        let heavy =
            matches!(request.body(), Body::ListConfigResources(_)) || request.work() + more > HEAVY * self.piece;
        let now = self.now.wall;
        // What a helper does is counted there.
        self.spent += if heavy { 0 } else { more };
        self.write(from, heavy, move || match request.body() {
            Body::DescribeCluster(r) => {
                answer(&request, &describe_cluster(&settings, &permit, &settings.cluster.to_string(), &r.0))
            }
            Body::DescribeQuorum(r) => match permit.pass().cluster(Action::Describe) {
                Ok(()) => answer(&request, &describe_quorum(&settings, &permit.peer, directory.safe(), now, r)),
                Err(e) => answer(&request, &DescribeQuorumResponse { error_code: e.code(), ..Default::default() }),
            },
            Body::DescribeUserScramCredentials(r) => match permit.pass().cluster(Action::Describe) {
                Ok(()) => answer(&request, &describe_users(users.as_deref(), r)),
                Err(e) => {
                    let (error_code, error_message) = (e.code(), Some(e.text()));
                    let refused =
                        DescribeUserScramCredentialsResponse { error_code, error_message, ..Default::default() };
                    answer(&request, &refused)
                }
            },
            Body::FindCoordinator(r) => answer(&request, &find_coordinator(&settings, &permit, r)),
            Body::ListConfigResources(r) => {
                list_configs(settings.node, &directory, permit.pass(), &request, &r.0.resource_types)
            }
            Body::DescribeConfigs(r) => describe_configs(&settings, &directory, permit.pass(), &request, r),
            _ => answer(&request, &versions(&directory, &settings, 0)),
        })
    }

    /// `create`: topics that are not there may still have to be created.
    pub(super) fn metadata(&mut self, from: Address, peer: &Arc<Peer>, request: Request, create: bool) -> State {
        let Body::Metadata(r) = request.body() else { unreachable!() };
        let permit = self.permit(peer);
        let (heavy, topics) = (request.work() > HEAVY * self.piece, &mut self.topics);
        let (creates, count) = if request.version < 4 || r.allow_auto_topic_creation {
            let view = self.directory.group_settings.read().unwrap();
            let enabled = view.broker("auto.create.topics.enable").map_or(self.settings.auto_create, |v| v == "true");
            (enabled, view.partitions(self.settings.partitions))
        } else {
            (false, 0)
        };
        if create && creates {
            let pass = permit.pass();
            let may = |name: &str| pass.topic(Action::Describe, name).and_then(|_| pass.create(name)).is_ok();
            let missing =
                |t: &(&str, Uuid)| t.1 == Uuid::ZERO && allowed(t.0) && topics.find(t.0, t.1).is_err() && may(t.0);
            let named = wanted(&self.settings, &request).into_iter().flatten();
            let missing: Vec<Box<str>> = named.filter(missing).map(|t| t.0.into()).collect();
            if !missing.is_empty() {
                // To create one is much more work than to find it.
                for part in missing.chunks((self.piece / 40).max(1)) {
                    self.events.push(Event::Ask(from, Ask::Make(part.to_vec(), count)));
                }
                return State::Topics(peer.clone(), request, missing.len());
            }
        }
        // Whoever asks for few topics may still ask for many partitions, and these are found quickly here.
        let found = wanted(&self.settings, &request).filter(|_| !heavy);
        let found = found.map(|list| sought(list, permit.pass(), creates, |name, id| topics.find(name, id).cloned()));
        let work = match &found {
            Some(list) => list.iter().map(|t| 1 + t.as_ref().map_or(0, |t| t.count() as usize)).sum(),
            None if heavy => request.work(),
            None => self.directory.count(),
        };
        let (settings, directory, heavy) = (self.settings.clone(), self.directory.clone(), work > HEAVY * self.piece);
        // What a helper does is counted there.
        self.spent += if heavy { 0 } else { work };
        self.write(from, heavy, move || {
            let found = found.unwrap_or_else(|| match wanted(&settings, &request) {
                Some(list) => sought(list, permit.pass(), creates, |name, id| directory.find(name, id)),
                None => all(&directory, permit.pass()),
            });
            describe(&settings, &permit, &settings.cluster.to_string(), &request, &found)
        })
    }
}

/// `creates`: a topic that is not there would have been created for somebody who may do that.
fn sought(
    list: Vec<(&str, Uuid)>,
    pass: Pass<'_>,
    creates: bool,
    mut find: impl FnMut(&str, Uuid) -> Result<Arc<Topic>, Error>,
) -> Vec<Sought> {
    let one = |(name, id): (&str, Uuid)| {
        let mut found = pass.check(Action::Describe, name, find(name, id));
        if creates && allowed(name) && found.as_ref().is_err_and(|e| *e == Error::UnknownTopicOrPartition) {
            found = pass.create(name).and(found);
        }
        found.map_err(|e| (name.into(), id, e))
    };
    list.into_iter().map(one).collect()
}

fn describe(settings: &Settings, permit: &Permit, cluster_id: &str, request: &Request, topics: &[Sought]) -> Answer {
    use metadata_response::*;
    let Body::Metadata(r) = request.body() else { unreachable!() };
    let (on_topic, on_cluster) = (r.include_topic_authorized_operations, r.include_cluster_authorized_operations);
    let (node, pass) = (settings.node, permit.pass());
    let (host, port) = address(settings, &permit.peer);
    let response = MetadataResponse {
        brokers: vec![MetadataResponseBroker { node_id: node, host, port, rack: None }],
        cluster_id: Some(cluster_id),
        controller_id: node,
        cluster_authorized_operations: pass.actions(on_cluster, access::Kind::Cluster, CLUSTER),
        ..Default::default()
    };
    // Only the index changes. Reuse the replica lists, even across topics.
    let mut part = MetadataResponsePartition {
        leader_id: node,
        leader_epoch: 0,
        replica_nodes: vec![node],
        isr_nodes: vec![node],
        ..Default::default()
    };
    let v = request.version;
    let w = respond_with::<MetadataResponse>(v, request.correlation, |w| {
        response.write_with_topics(w, v, |w, compact| {
            w.list(Some(topics), compact, |w, topic| match topic {
                Ok(t) => {
                    let topic = MetadataResponseTopic {
                        name: Some(&t.name),
                        topic_id: t.id,
                        is_internal: INTERNAL.contains(&t.name.as_ref()),
                        topic_authorized_operations: pass.actions(on_topic, access::Kind::Topic, &t.name),
                        ..Default::default()
                    };
                    topic.write_with_partitions(w, v, |w, compact| {
                        w.items(0..t.count(), compact, |w, index| {
                            part.partition_index = index as i32;
                            part.write(w, v);
                        });
                    });
                }
                Err((name, topic_id, e)) => {
                    let named = *topic_id == Uuid::ZERO;
                    let error = if named && !allowed(name) { Error::InvalidTopic } else { *e };
                    MetadataResponseTopic {
                        error_code: error.code(),
                        name: named.then_some(name),
                        topic_id: *topic_id,
                        ..Default::default()
                    }
                    .write(w, v);
                }
            });
        });
    });
    Answer::Bytes(w.buf)
}

fn describe_cluster<'a>(
    settings: &'a Settings,
    permit: &'a Permit,
    cluster_id: &'a str,
    r: &DescribeClusterRequest,
) -> DescribeClusterResponse<'a> {
    use describe_cluster_response::*;
    let asked = r.include_cluster_authorized_operations;
    let (host, port) = address(settings, &permit.peer);
    DescribeClusterResponse {
        cluster_id,
        controller_id: settings.node,
        brokers: vec![DescribeClusterBroker { broker_id: settings.node, host, port, ..Default::default() }],
        cluster_authorized_operations: permit.pass().actions(asked, access::Kind::Cluster, CLUSTER),
        ..Default::default()
    }
}

/// Who may sign in with a password, and how. Nobody can, if the server was started without a file of users.
fn describe_users<'a>(
    users: Option<&'a Users>,
    r: &DescribeUserScramCredentialsRequest<'a>,
) -> DescribeUserScramCredentialsResponse<'a> {
    use describe_user_scram_credentials_response::*;
    let all = users.map(Users::list).unwrap_or_default();
    let one = |user: &'a str, twice: bool| {
        let found = all.get(user).filter(|_| !twice);
        let error = match found {
            Some(_) => Error::None,
            None if twice => Error::DuplicateResource,
            None => Error::ResourceNotFound,
        };
        let info = |(mechanism, iterations): &(_, u32)| CredentialInfo {
            // Kafka counts from one: 0 is a mechanism that it does not know.
            mechanism: *mechanism as i8 + 1,
            iterations: *iterations as i32,
        };
        DescribeUserScramCredentialsResult {
            user,
            error_code: error.code(),
            error_message: (error != Error::None).then_some(error.text()),
            credential_infos: found.into_iter().flatten().map(info).collect(),
        }
    };
    let results = match r.users.as_ref().filter(|u| !u.is_empty()) {
        None => all.keys().map(|name| one(name, false)).collect(),
        Some(asked) => {
            let mut times = HashMap::new();
            asked.iter().for_each(|u| *times.entry(u.name).or_insert(0) += 1);
            asked.iter().filter_map(|u| Some(one(u.name, times.remove(u.name)? > 1))).collect()
        }
    };
    DescribeUserScramCredentialsResponse { results, ..Default::default() }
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

/// What the key of a coordinator is. The other kind is a transactional id.
const GROUP: i8 = 0;

/// One server is the coordinator of every group.
fn find_coordinator<'a>(
    settings: &'a Settings,
    permit: &'a Permit,
    r: &FindCoordinatorRequest<'a>,
) -> FindCoordinatorResponse<'a> {
    use find_coordinator_response::*;
    let ((host, port), node_id) = (address(settings, &permit.peer), settings.node);
    let kind = if r.key_type == GROUP { access::Kind::Group } else { access::Kind::Transaction };
    let refused = |key| match permit.pass().may(Action::Describe, kind, key) {
        true => None,
        false if r.key_type == GROUP => Some(Error::GroupNotAllowed),
        false => Some(Error::TransactionNotAllowed),
    };
    let one = |key| match refused(key) {
        None => Coordinator { key, node_id, host, port, ..Default::default() },
        Some(e) => Coordinator { key, node_id: -1, port: -1, error_code: e.code(), ..Default::default() },
    };
    let coordinators = Front::once(settings, r.coordinator_keys.iter().copied()).into_iter().map(one).collect();
    // Older versions ask about one, which has a place of its own.
    match refused(r.key).filter(|_| r.coordinator_keys.is_empty()) {
        None => FindCoordinatorResponse { node_id, host, port, coordinators, ..Default::default() },
        Some(e) => {
            FindCoordinatorResponse { node_id: -1, port: -1, error_code: e.code(), coordinators, ..Default::default() }
        }
    }
}

fn list_configs(node: i32, directory: &Directory, pass: Pass<'_>, request: &Request, types: &[i8]) -> Answer {
    use list_config_resources_response::*;
    const BROKER_LOGGER: i8 = 8;
    const CLIENT_METRICS: i8 = 16;
    let mut response = ListConfigResourcesResponse::default();
    let v = request.version;
    if let Err(e) = pass.cluster(Action::DescribeConfigs) {
        response.error_code = e.code();
    } else if types
        .iter()
        .any(|&kind| !matches!(kind, OF_TOPIC | OF_SERVER | BROKER_LOGGER | OF_GROUP | CLIENT_METRICS))
    {
        response.error_code = Error::UnsupportedVersion.code();
    } else if v > 0 {
        // Version zero asks for client metrics alone. There are no client metrics subscriptions here.
        let wanted = |kind| types.is_empty() || types.contains(&kind);
        let mut names: Vec<(i8, Arc<str>)> = Vec::new();
        for kind in [OF_GROUP, BROKER_LOGGER, OF_SERVER, OF_TOPIC].into_iter().filter(|&k| wanted(k)) {
            if matches!(kind, BROKER_LOGGER | OF_SERVER) {
                names.push((kind, node.to_string().into()));
                continue;
            }
            // Take names in pages so a long answer never holds up a change to the directory.
            const PAGE: usize = 256;
            let mut last: Option<Arc<str>> = None;
            loop {
                let cursor = last.as_deref().unwrap_or("");
                let (page, next) = if kind == OF_GROUP {
                    directory.group_settings.read().unwrap().after(cursor, PAGE, pass.is_migration())
                } else {
                    let topics = directory.after(cursor, PAGE);
                    let next = topics.get(PAGE - 1).map(|t| t.name.clone());
                    (topics.iter().map(|t| t.name.clone()).collect(), next)
                };
                names.extend(page.into_iter().map(|name| (kind, name)));
                last = next;
                if last.is_none() {
                    break;
                }
            }
        }
        let w = respond_with::<ListConfigResourcesResponse>(v, request.correlation, |w| {
            response.write_with_config_resources(w, v, |w, compact| {
                w.list(Some(&names), compact, |w, (kind, resource_name)| {
                    ConfigResource { resource_name, resource_type: *kind }.write(w, v);
                });
            });
        });
        return Answer::Bytes(w.buf);
    }
    answer(request, &response)
}

fn describe_configs(
    settings: &Settings,
    directory: &Directory,
    pass: Pass<'_>,
    request: &Request,
    r: &DescribeConfigsRequest<'_>,
) -> Answer {
    use describe_configs_response::*;
    let node = settings.node.to_string();
    let mut start = settings.group_config.clone();
    start.push(("num.partitions".into(), settings.partitions.to_string()));
    start.push(("auto.create.topics.enable".into(), settings.auto_create.to_string()));
    if let Some(most) = settings.most {
        start.push(("velocior.max.log.bytes".into(), most.to_string()));
    }
    let broker = directory.group_settings.read().unwrap().read(OF_SERVER, &node);
    let one = |name, value, kind, about| Shown { name, value, source: GIVEN_AT_START, kind, about, default: None };
    let server = [
        one("node.id", &node[..], Kind::Int(0), "The number of this server."),
        one("delete.topic.enable", "true", Kind::Bool, "Topics can be deleted."),
        one("default.replication.factor", "1", Kind::Int(1), "One server keeps one copy."),
        one("min.insync.replicas", "1", Kind::Int(1), "One server keeps one copy."),
    ];
    let resources = r.resources.iter().map(|x| (x.resource_type, x.resource_name, x.configuration_keys.as_deref()));
    let resources = Front::once(settings, resources);
    let named = |name: &str| pass.topic(Action::DescribeConfigs, name).and_then(|_| directory.entry(name, Uuid::ZERO));
    let entry = |x: &(i8, &str, _)| (x.0 == OF_TOPIC).then(|| named(x.1));
    let may = pass.cluster(Action::DescribeConfigs);
    let topics: Vec<Option<Result<Entry, Error>>> = resources.iter().map(entry).collect();
    let found = resources.iter().zip(&topics).map(|(x, topic)| match (x.0, topic) {
        (_, Some(Ok((_, set)))) => Ok(configs::of_topic(set)),
        (_, Some(Err(e))) => Err((*e, e.text().to_string())),
        (OF_GROUP, _) => pass.group(Action::DescribeConfigs, x.1).map_err(|e| (e, e.text().into())).and_then(|()| {
            if x.1.is_empty() {
                Err((Error::InvalidGroupId, Error::InvalidGroupId.text().into()))
            } else {
                Ok(Vec::new())
            }
        }),
        (OF_SERVER, _) if may.is_err() => Err((Error::ClusterNotAllowed, Error::ClusterNotAllowed.text().into())),
        (OF_SERVER, _) if x.1.is_empty() || x.1 == node => Ok(server.to_vec()),
        (OF_SERVER, _) => Err((Error::InvalidRequest, format!("There is no server {}.", x.1))),
        (n, _) => Err((Error::InvalidRequest, format!("Nothing of type {n} has settings here."))),
    });
    let found: Vec<_> = found.collect();
    let settings_for: Vec<_> = resources
        .iter()
        .zip(&found)
        .map(|((kind, name, _), found)| {
            (found.is_ok() && matches!(*kind, OF_GROUP | OF_SERVER))
                .then(|| directory.group_settings.read().unwrap().read(*kind, name))
        })
        .collect();
    let results =
        resources.iter().zip(&found).zip(&settings_for).map(|(((resource_type, resource_name, keys), found), view)| {
            let wanted = |s: &&Shown<'_>| keys.is_none_or(|k| k.contains(&s.name));
            let base = DescribeConfigsResult { resource_type: *resource_type, resource_name, ..Default::default() };
            match found {
                Err((e, text)) => DescribeConfigsResult { error_code: e.code(), error_message: Some(text), ..base },
                Ok(all) => {
                    let mut configs: Vec<_> = all
                        .iter()
                        .filter(wanted)
                        .map(|s| {
                            let mut result = shown(s, r);
                            if let Some(parent) = group_settings::parent(s.name).filter(|_| *resource_type == OF_TOPIC)
                            {
                                let sizes = broker.sources(&start, OF_SERVER, parent);
                                if s.source == DEFAULT {
                                    result.value = Some(sizes[0].1);
                                    result.config_source = sizes[0].2;
                                }
                                if r.include_synonyms {
                                    result.synonyms.retain(|s| s.source != DEFAULT);
                                    result.synonyms.extend(sizes.iter().map(|&(name, value, source)| {
                                        DescribeConfigsSynonym { name, value: Some(value), source }
                                    }));
                                }
                            }
                            result
                        })
                        .collect();
                    if let Some(view) = view {
                        for k in group_settings::options(*resource_type) {
                            if keys.is_some_and(|keys| !keys.contains(&k.name)) {
                                continue;
                            }
                            let sources = view.sources(&start, *resource_type, k);
                            let (_, value, config_source) = sources[0];
                            let synonym = |(name, v, source)| DescribeConfigsSynonym { name, value: Some(v), source };
                            configs.push(DescribeConfigsResourceResult {
                                name: k.name,
                                value: Some(value),
                                config_source,
                                config_type: k.kind.code(),
                                documentation: r.include_documentation.then_some(k.about),
                                synonyms: if r.include_synonyms {
                                    sources.into_iter().map(synonym).collect()
                                } else {
                                    Vec::new()
                                },
                                ..Default::default()
                            });
                        }
                    }
                    DescribeConfigsResult { configs, ..base }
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

#[test]
fn metadata_lists_every_partition_in_every_version() {
    use crate::{
        buf::Buf,
        protocol::request::{ask, hear},
    };
    let settings = Settings { node: 17, ..Settings::default() };
    let peer = Arc::new(Peer::new("local".into(), ("here".into(), 9092)));
    let permit = Permit { peer, rules: None, open: true };
    let existing = |id, name, n| Ok(Arc::new(Topic::new(Uuid([id; 16]), name, configs::Limits::new(&[]), 0, n)));
    let topics = [
        existing(1, "first", 130),
        Err(("missing".into(), Uuid::ZERO, Error::UnknownTopicOrPartition)),
        existing(2, "last", 1),
    ];
    let (first, last) = MetadataResponse::VERSIONS;
    for v in first..=last {
        let frame = ask(&MetadataRequest::default(), v, 42, "test");
        let request = Request::read(Arc::new(Buf::copy(&frame[4..]))).unwrap();
        let Answer::Bytes(bytes) = describe(&settings, &permit, "cluster", &request, &topics) else { panic!() };
        let (correlation, response) = hear::<MetadataResponse>(&bytes[4..], v).unwrap();
        assert_eq!(correlation, 42);
        assert_eq!(response.topics.len(), 3);
        assert_eq!(response.topics[1].error_code, Error::UnknownTopicOrPartition.code());
        for (topic, count) in response.topics.iter().zip([130, 0, 1]) {
            assert_eq!(topic.partitions.len(), count);
            for (i, part) in topic.partitions.iter().enumerate() {
                assert_eq!(part.partition_index, i as i32);
                assert_eq!(part.leader_id, 17);
                assert_eq!(part.replica_nodes, [17]);
                assert_eq!(part.isr_nodes, [17]);
            }
        }
        assert_eq!(respond(&response, v, correlation).buf, bytes);
    }
}
