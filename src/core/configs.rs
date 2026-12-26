//! Topic settings: the names Kafka knows, their defaults, which values are allowed, and the requests that show and change them.
use super::{
    Call, Core, Out, answer,
    change::Change,
    topics::{Topic, twice},
};
use crate::protocol::{error::Error, messages::*, wire::Uuid};
use Kind::*;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Kind {
    Bool,
    Int(i64),
    Long(i64),
    Ratio,
    OneOf(&'static [&'static str]),
    Some(&'static [&'static str]),
    Any,
    Text,
}

impl Kind {
    /// The number the protocol uses for the type.
    pub fn code(self) -> i8 {
        match self {
            Bool => 1,
            OneOf(_) | Text => 2,
            Int(_) => 3,
            Long(_) => 5,
            Ratio => 6,
            Some(_) | Any => 7,
        }
    }

    fn allows(self, v: &str) -> bool {
        match self {
            Bool => v == "true" || v == "false",
            Int(least) => v.parse::<i32>().is_ok_and(|n| n as i64 >= least),
            Long(least) => v.parse::<i64>().is_ok_and(|n| n >= least),
            Ratio => v.parse::<f64>().is_ok_and(|n| (0.0..=1.0).contains(&n)),
            OneOf(all) => all.contains(&v),
            Some(all) => !v.is_empty() && v.split(',').all(|x| all.contains(&x.trim())),
            Any => true,
            Text => v.len() <= 1024,
        }
    }
}

pub struct Known {
    pub name: &'static str,
    pub kind: Kind,
    pub default: &'static str,
    pub about: &'static str,
}

macro_rules! known {
    ($($name:literal $kind:expr, $default:literal, $about:literal;)*) => {
        &[$(Known { name: $name, kind: $kind, default: $default, about: $about }),*]
    };
}

const FOREVER: &str = "9223372036854775807";
const NO_EFFECT: &str = "Accepted so that existing tools and scripts work. This server has no use for it.";

/// Every topic setting of Kafka 4.4. Those that describe how Kafka lays out its files are accepted and change nothing.
#[rustfmt::skip]
pub const TOPIC: &[Known] = known! {
    "cleanup.policy" Some(&["delete", "compact"]), "delete", "What happens to old records: delete them, or keep the last one for each key.";
    "compression.type" OneOf(&["producer", "gzip", "snappy", "lz4", "zstd", "uncompressed"]), "producer", "Batches are stored the way the producer compressed them.";
    "compression.gzip.level" Int(-1), "-1", "";
    "compression.lz4.level" Int(1), "9", "";
    "compression.zstd.level" Int(-131072), "3", "";
    "delete.retention.ms" Long(0), "86400000", "How long the marker of a deleted key is kept in a compacted topic.";
    "file.delete.delay.ms" Long(0), "60000", "";
    "flush.messages" Long(1), "9223372036854775807", "";
    "flush.ms" Long(0), "9223372036854775807", "";
    "follower.replication.throttled.replicas" Any, "", "";
    "index.interval.bytes" Int(0), "4096", "";
    "leader.replication.throttled.replicas" Any, "", "";
    "local.retention.bytes" Long(-2), "-2", "";
    "local.retention.ms" Long(-2), "-2", "";
    "max.compaction.lag.ms" Long(1), "9223372036854775807", "";
    "max.message.bytes" Int(0), "1048588", "The largest record batch the topic accepts, in bytes.";
    "message.timestamp.after.max.ms" Long(0), "3600000", "How far in the future the time of a record may be.";
    "message.timestamp.before.max.ms" Long(0), "9223372036854775807", "How far in the past the time of a record may be.";
    "message.timestamp.type" OneOf(&["CreateTime", "LogAppendTime"]), "CreateTime", "Whether records carry the producer's time or the time they arrived.";
    "min.cleanable.dirty.ratio" Ratio, "0.5", "";
    "min.compaction.lag.ms" Long(0), "0", "";
    "min.insync.replicas" Int(1), "1", "";
    "preallocate" Bool, "false", "";
    "remote.log.copy.disable" Bool, "false", "";
    "remote.log.delete.on.disable" Bool, "false", "";
    "remote.storage.enable" Bool, "false", "";
    "retention.bytes" Long(-1), "-1", "How many bytes each partition keeps. -1 means no limit.";
    "retention.ms" Long(-1), "604800000", "How long records are kept. -1 means for ever.";
    "segment.bytes" Int(1048576), "1073741824", "";
    "segment.index.bytes" Int(4), "10485760", "";
    "segment.jitter.ms" Long(0), "0", "";
    "segment.ms" Long(1), "604800000", "";
    "unclean.leader.election.enable" Bool, "false", "";
};

impl Known {
    pub fn text(&self) -> &'static str {
        if self.about.is_empty() { NO_EFFECT } else { self.about }
    }
}

/// Settings that begin like this belong to the people who run the server, such as `label.owner`. Kafka allows none of these.
const LABEL: &str = "label.";
static OWN: Known = Known {
    name: LABEL,
    kind: Text,
    default: "",
    about: "A label that says something about the topic. The server only keeps it.",
};

pub fn find(name: &str) -> Option<&'static Known> {
    let own = name.strip_prefix(LABEL).is_some_and(|n| (1..=100).contains(&n.len()));
    TOPIC.iter().find(|k| k.name == name).or(own.then_some(&OWN))
}

/// Nothing when the value is fine, otherwise what is wrong with it.
pub fn check(name: &str, value: &str) -> Option<String> {
    match find(name) {
        None => Option::Some(format!("Unknown topic config name: {name}")),
        Option::Some(k) if !k.kind.allows(value) => {
            Option::Some(format!("Invalid value {value} for configuration {name}"))
        }
        _ => None,
    }
}

/// The kinds of things that have settings, as the protocol numbers them.
const OF_TOPIC: i8 = 2;
const OF_SERVER: i8 = 4;
/// Where a value comes from.
const SET: i8 = 1;
const GIVEN_AT_START: i8 = 4;
const DEFAULT: i8 = 5;

type Refusal = (Error, String);

/// One value and everything a client may want to know about it.
struct Shown<'a> {
    name: &'a str,
    value: &'a str,
    source: i8,
    kind: Kind,
    about: &'a str,
    /// What it would be if nobody had set it.
    default: Option<&'a str>,
}

/// All settings of a topic: those Kafka knows, then its labels.
fn of_topic(t: &Topic) -> Vec<Shown<'_>> {
    let own = |name: &str| t.configs.iter().find(|c| c.0 == name).map(|c| c.1.as_str());
    let known = TOPIC.iter().map(|k| Shown {
        name: k.name,
        value: own(k.name).unwrap_or(k.default),
        source: if own(k.name).is_some() { SET } else { DEFAULT },
        kind: k.kind,
        about: k.text(),
        default: Option::Some(k.default),
    });
    let labels = t.configs.iter().filter(|c| c.0.starts_with(LABEL)).map(|c| Shown {
        name: &c.0,
        value: &c.1,
        source: SET,
        kind: Text,
        about: OWN.about,
        default: None,
    });
    known.chain(labels).collect()
}

/// What an incremental change does with a value.
fn combine(k: &Known, old: &str, operation: i8, value: Option<&str>) -> Result<Option<String>, Refusal> {
    let list = || old.split(',').map(str::trim).filter(|x| !x.is_empty());
    let one = || value.ok_or_else(|| (Error::InvalidRequest, format!("There is no value for {}.", k.name)));
    let is_list = matches!(k.kind, Some(_) | Any);
    match operation {
        0 => Ok(Option::Some(one()?.to_string())),
        1 => Ok(None),
        2 | 3 if !is_list => {
            Err((Error::InvalidConfig, format!("{} is not a list, so nothing can be added to it or removed.", k.name)))
        }
        2 => {
            let new: Vec<&str> = one()?.split(',').map(str::trim).collect();
            let all: Vec<&str> = list().chain(new.iter().copied().filter(|x| !list().any(|y| y == *x))).collect();
            Ok(Option::Some(all.join(",")))
        }
        3 => {
            let less: Vec<&str> = one()?.split(',').map(str::trim).collect();
            Ok(Option::Some(list().filter(|x| !less.contains(x)).collect::<Vec<_>>().join(",")))
        }
        n => Err((Error::InvalidRequest, format!("There is no operation {n} for a setting."))),
    }
}

impl Core {
    pub(super) fn describe_configs(&mut self, call: &Call, r: &DescribeConfigsRequest<'_>, out: &mut Out) {
        use describe_configs_response::*;
        let node = self.settings.node.to_string();
        let partitions = self.settings.partitions.to_string();
        let server =
            |name, value, kind, about| Shown { name, value, source: GIVEN_AT_START, kind, about, default: None };
        let own = [
            server("node.id", &node, Int(0), "The number of this server."),
            server("num.partitions", &partitions, Int(1), "How many partitions a topic gets if nobody says."),
            server(
                "auto.create.topics.enable",
                if self.settings.auto_create { "true" } else { "false" },
                Bool,
                "Whether a topic is created when somebody asks for it.",
            ),
            server("delete.topic.enable", "true", Bool, "Topics can be deleted."),
            server("default.replication.factor", "1", Int(1), "One server keeps one copy."),
            server("min.insync.replicas", "1", Int(1), "One server keeps one copy."),
        ];
        let mut after = 0;
        let results = r.resources.iter().map(|x| {
            let found = match x.resource_type {
                OF_TOPIC => {
                    after = after.max(self.topics.based_on(x.resource_name, Uuid::ZERO));
                    self.topics.find(x.resource_name, Uuid::ZERO).map(of_topic).map_err(|e| (e, e.text().to_string()))
                }
                OF_SERVER if x.resource_name.is_empty() || x.resource_name == node => {
                    Ok(own.iter().map(|s| Shown { ..*s }).collect())
                }
                OF_SERVER => Err((Error::InvalidRequest, format!("There is no server {}.", x.resource_name))),
                n => Err((Error::InvalidRequest, format!("Nothing of type {n} has settings here."))),
            };
            let base = DescribeConfigsResult {
                resource_type: x.resource_type,
                resource_name: x.resource_name,
                ..Default::default()
            };
            (base, found)
        });
        let results: Vec<_> = results.collect();
        let wanted =
            |i: usize, name: &str| r.resources[i].configuration_keys.as_ref().is_none_or(|k| k.contains(&name));
        let results = results.iter().enumerate().map(|(i, (base, found))| match found {
            Err((e, text)) => {
                DescribeConfigsResult { error_code: e.code(), error_message: Option::Some(text), ..base.clone() }
            }
            Ok(all) => DescribeConfigsResult {
                configs: all
                    .iter()
                    .filter(|s| wanted(i, s.name))
                    .map(|s| DescribeConfigsResourceResult {
                        name: s.name,
                        value: Option::Some(s.value),
                        read_only: s.source == GIVEN_AT_START,
                        config_source: s.source,
                        config_type: s.kind.code(),
                        documentation: r.include_documentation.then_some(s.about),
                        synonyms: if r.include_synonyms {
                            let own = (s.source != DEFAULT).then_some((s.value, s.source));
                            let all = own.into_iter().chain(s.default.map(|d| (d, DEFAULT)));
                            all.map(|(v, source)| DescribeConfigsSynonym {
                                name: s.name,
                                value: Option::Some(v),
                                source,
                            })
                            .collect()
                        } else {
                            Vec::new()
                        },
                        ..Default::default()
                    })
                    .collect(),
                ..base.clone()
            },
        });
        let answer = answer(call, &DescribeConfigsResponse { results: results.collect(), ..Default::default() });
        self.reply_after(after, call.from, answer, out);
    }

    /// Gives a topic new settings. `plan` gets the old ones, and says which there will be or what is wrong.
    fn configure(
        &mut self,
        kind: i8,
        name: &str,
        check_only: bool,
        plan: impl FnOnce(&[(String, String)]) -> Result<Vec<(String, String)>, Refusal>,
    ) -> Result<(), Refusal> {
        match kind {
            OF_TOPIC => {}
            OF_SERVER => {
                let text = "The settings of the server are given when it starts and cannot change while it runs.";
                return Err((Error::InvalidRequest, text.into()));
            }
            n => return Err((Error::InvalidRequest, format!("Nothing of type {n} has settings here."))),
        }
        let topic = self.topics.find(name, Uuid::ZERO).map_err(|e| (e, e.text().to_string()))?;
        let (id, new) = (topic.id, plan(&topic.configs)?);
        if let Option::Some(problem) = new.iter().find_map(|(name, value)| check(name, value)) {
            return Err((Error::InvalidConfig, problem));
        }
        if !check_only {
            let configs = new.iter().map(|c| (c.0.as_str(), c.1.as_str())).collect();
            self.change(&Change::Configs { id, configs });
        }
        Ok(())
    }

    /// Replaces all settings at once, as older clients do.
    pub(super) fn alter_configs(&mut self, call: &Call, r: &AlterConfigsRequest<'_>, out: &mut Out) {
        use alter_configs_response::*;
        let mut results = Vec::new();
        for x in &r.resources {
            let new = |c: &alter_configs_request::AlterableConfig<'_>| Option::Some((c.name.into(), c.value?.into()));
            let result = self.configure(x.resource_type, x.resource_name, r.validate_only, |_| {
                Ok(x.configs.iter().filter_map(new).collect())
            });
            results.push((x.resource_type, x.resource_name, result));
        }
        let responses = results.iter().map(|(resource_type, resource_name, result)| AlterConfigsResourceResponse {
            error_code: result.as_ref().err().map_or(0, |e| e.0.code()),
            error_message: result.as_ref().err().map(|e| &e.1[..]),
            resource_type: *resource_type,
            resource_name,
        });
        let answer = answer(call, &AlterConfigsResponse { responses: responses.collect(), ..Default::default() });
        self.reply_after(self.topics.last, call.from, answer, out);
    }

    pub(super) fn change_configs(&mut self, call: &Call, r: &IncrementalAlterConfigsRequest<'_>, out: &mut Out) {
        use incremental_alter_configs_response::*;
        let mut results = Vec::new();
        let twice_there = twice(r.resources.iter().map(|x| (x.resource_type, x.resource_name)));
        for x in &r.resources {
            let result = if twice_there.contains(&(x.resource_type, x.resource_name)) {
                Err((Error::InvalidRequest, "The request names this resource twice.".to_string()))
            } else {
                self.configure(x.resource_type, x.resource_name, r.validate_only, |old| {
                    let mut new = old.to_vec();
                    let twice = twice(x.configs.iter().map(|c| c.name));
                    for c in &x.configs {
                        if twice.contains(c.name) {
                            return Err((Error::InvalidRequest, format!("The request names {} twice.", c.name)));
                        }
                        let k = find(c.name)
                            .ok_or_else(|| (Error::InvalidConfig, format!("Unknown topic config name: {}", c.name)))?;
                        let at = new.iter().position(|n| n.0 == c.name);
                        let value = combine(k, at.map_or(k.default, |i| &new[i].1), c.config_operation, c.value)?;
                        match (at, value) {
                            (Option::Some(i), Option::Some(v)) => new[i].1 = v,
                            (Option::Some(i), None) => drop(new.remove(i)),
                            (None, Option::Some(v)) => new.push((c.name.into(), v)),
                            (None, None) => {}
                        }
                    }
                    Ok(new)
                })
            };
            results.push((x.resource_type, x.resource_name, result));
        }
        let responses = results.iter().map(|(resource_type, resource_name, result)| AlterConfigsResourceResponse {
            error_code: result.as_ref().err().map_or(0, |e| e.0.code()),
            error_message: result.as_ref().err().map(|e| &e.1[..]),
            resource_type: *resource_type,
            resource_name,
        });
        let answer =
            answer(call, &IncrementalAlterConfigsResponse { responses: responses.collect(), ..Default::default() });
        self.reply_after(self.topics.last, call.from, answer, out);
    }
}

/// The settings the server acts on, read once and kept as numbers.
#[derive(Debug, Clone, PartialEq)]
pub struct Limits {
    pub message: u32,
    pub retention_ms: i64,
    pub retention_bytes: i64,
    pub delete: bool,
    pub compact: bool,
    pub stamp: bool,
    pub early: i64,
    pub late: i64,
}

impl Limits {
    pub fn new(set: &[(String, String)]) -> Limits {
        let value = |name: &str| {
            let own = set.iter().find(|s| s.0 == name).map(|s| s.1.as_str());
            own.unwrap_or_else(|| find(name).map_or(FOREVER, |k| k.default))
        };
        let number = |name: &str| value(name).parse::<i64>().unwrap_or(i64::MAX);
        let policy = |p: &str| value("cleanup.policy").split(',').any(|x| x.trim() == p);
        Limits {
            message: number("max.message.bytes") as u32,
            retention_ms: number("retention.ms"),
            retention_bytes: number("retention.bytes"),
            delete: policy("delete"),
            compact: policy("compact"),
            stamp: value("message.timestamp.type") == "LogAppendTime",
            early: number("message.timestamp.before.max.ms"),
            late: number("message.timestamp.after.max.ms"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid_and_overrides_count() {
        TOPIC.iter().for_each(|k| assert_eq!(check(k.name, k.default), None, "{}", k.name));
        assert!(
            check("retention.ms", "-2").is_some()
                && check("retention.ms", "soon").is_some()
                && check("nope", "1").is_some()
        );
        assert!(check("cleanup.policy", "compact,delete").is_none() && check("cleanup.policy", "shred").is_some());
        let l = Limits::new(&[("retention.ms".into(), "5".into()), ("cleanup.policy".into(), "compact".into())]);
        assert_eq!((l.retention_ms, l.message, l.delete, l.compact), (5, 1_048_588, false, true));
    }
}
