//! Topic and group settings: the names Kafka knows, their defaults, which values are allowed, and the requests that show and change them.
use super::group_settings::{self, OF_GROUP};
use super::{Call, Core, Out, access::Action, answer, change::Change, directory::Configs, topics::twice};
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
    Header,
}

const TEXT_BYTES: usize = 1024;

impl Kind {
    /// Bound incoming values before combining lists and check the result against the same limit.
    pub(super) fn broker_limit(self) -> usize {
        match self {
            Header | Text => TEXT_BYTES,
            _ => 64,
        }
    }

    /// The number the protocol uses for the type.
    pub fn code(self) -> i8 {
        match self {
            Bool => 1,
            OneOf(_) | Text | Header => 2,
            Int(_) => 3,
            Long(_) => 5,
            Ratio => 6,
            Some(_) | Any => 7,
        }
    }

    pub(super) fn allows(self, v: &str) -> bool {
        match self {
            Bool => v == "true" || v == "false",
            Int(least) => v.parse::<i32>().is_ok_and(|n| n as i64 >= least),
            Long(least) => v.parse::<i64>().is_ok_and(|n| n >= least),
            Ratio => v.parse::<f64>().is_ok_and(|n| (0.0..=1.0).contains(&n)),
            OneOf(all) => all.contains(&v),
            Some(all) => !v.is_empty() && v.split(',').all(|x| all.contains(&x.trim())),
            Any => true,
            Text => v.len() <= TEXT_BYTES,
            Header => (1..=TEXT_BYTES).contains(&v.len()),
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
    ($($name:literal $kind:expr, $default:expr, $about:literal;)*) => {
        &[$(Known { name: $name, kind: $kind, default: $default, about: $about }),*]
    };
}

pub(super) use known;
pub(super) const MESSAGE_DEFAULT: &str = "1048588";
const FOREVER: &str = "9223372036854775807";
const NO_EFFECT: &str = "Accepted so that existing tools and scripts work. This server has no use for it.";

pub(super) const STRATEGY: Kind = OneOf(&["", "offset", "timestamp", "header"]);

/// Every topic setting of Kafka 4.4. Those that describe how Kafka lays out its files are accepted and change nothing.
#[rustfmt::skip]
pub const TOPIC: &[Known] = known! {
    "cleanup.policy" Some(&["delete", "compact"]), "delete", "What happens to old records: delete them, or keep the last one for each key.";
    "compaction.strategy" STRATEGY, "offset", "Keep the highest offset, timestamp or header value for each key.";
    "compaction.strategy.header" Header, "version", "Name of the header containing the signed 64-bit version.";
    "compression.type" OneOf(&["producer", "gzip", "snappy", "lz4", "zstd", "uncompressed"]), "producer", "Batches are stored the way the producer compressed them.";
    "compression.gzip.level" Int(-1), "-1", "";
    "compression.lz4.level" Int(1), "9", "";
    "compression.zstd.level" Int(-131072), "3", "";
    "delete.retention.ms" Long(0), "86400000", "How long the marker of a deleted key is kept in a compacted topic.";
    "errors.deadletterqueue.group.enable" Bool, "false", "";
    "file.delete.delay.ms" Long(0), "60000", "";
    "flush.messages" Long(1), "9223372036854775807", "";
    "flush.ms" Long(0), "9223372036854775807", "";
    "follower.replication.throttled.replicas" Any, "", "";
    "index.interval.bytes" Int(0), "4096", "";
    "leader.replication.throttled.replicas" Any, "", "";
    "local.retention.bytes" Long(-2), "-2", "";
    "local.retention.ms" Long(-2), "-2", "";
    "max.compaction.lag.ms" Long(1), "9223372036854775807", "";
    "max.decompressed.message.bytes" Int(1), "2147483639", "";
    "max.message.bytes" Int(0), MESSAGE_DEFAULT, "The largest record batch the topic accepts, in bytes.";
    "message.timestamp.after.max.ms" Long(0), "3600000", "How far in the future the time of a record may be.";
    "message.timestamp.before.max.ms" Long(0), "9223372036854775807", "How far in the past the time of a record may be.";
    "message.timestamp.type" OneOf(&["CreateTime", "LogAppendTime"]), "CreateTime", "Whether records carry the producer's time or the time they arrived.";
    "min.cleanable.dirty.ratio" Ratio, "0.5", "";
    "min.compaction.lag.ms" Long(0), "0", "";
    "min.insync.replicas" Int(1), "1", "";
    "preallocate" Bool, "false", "";
    "remote.copy.lag.bytes" Long(-1), "-1", "";
    "remote.copy.lag.ms" Long(-1), "0", "";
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
pub const OF_TOPIC: i8 = 2;
pub const OF_SERVER: i8 = 4;
/// Where a value comes from.
pub const SET: i8 = 1;
pub const GIVEN_AT_START: i8 = 4;
pub const DEFAULT: i8 = 5;

type Refusal = (Error, String);

/// One value and everything a client may want to know about it.
#[derive(Clone)]
pub struct Shown<'a> {
    pub name: &'a str,
    pub value: &'a str,
    pub source: i8,
    pub kind: Kind,
    pub about: &'a str,
    /// What it would be if nobody had set it.
    pub default: Option<&'a str>,
}

/// All settings of a topic, when these were set: those Kafka knows, then its labels.
pub fn of_topic(set: &Configs) -> Vec<Shown<'_>> {
    let own = |name: &str| set.iter().find(|c| c.0 == name).map(|c| c.1.as_str());
    let known = TOPIC.iter().map(|k| Shown {
        name: k.name,
        value: own(k.name).unwrap_or(k.default),
        source: if own(k.name).is_some() { SET } else { DEFAULT },
        kind: k.kind,
        about: k.text(),
        default: Option::Some(k.default),
    });
    let labels = set.iter().filter(|c| c.0.starts_with(LABEL)).map(|c| Shown {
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

/// A broker request may not install a Java provider or use it to resolve a file or environment variable.
/// Name only public classes and the placeholder syntax. Never echo a value, a path, or the key inside a placeholder.
fn providers<'a>(kind: i8, settings: impl Iterator<Item = (&'a str, Option<&'a str>)>) -> Result<(), Refusal> {
    if kind != OF_SERVER {
        return Ok(());
    }
    let mut provider = false;
    for (key, v) in settings {
        if key == "config.providers" || key.starts_with("config.providers.") {
            provider = true;
            if key.ends_with(".class")
                && v == Option::Some("org.apache.kafka.common.config.provider.FileConfigProvider")
            {
                return Err((Error::InvalidRequest,
                    "org.apache.kafka.common.config.provider.FileConfigProvider is not allowed. Replace file references such as ${file:...} with literal settings.".into()));
            }
        }
    }
    if provider {
        return Err((
            Error::InvalidRequest,
            "External configuration providers are not allowed. Use literal settings.".into(),
        ));
    }
    Ok(())
}

impl Core {
    /// Gives a resource new settings. `plan` gets the old ones, and says which there will be or what is wrong.
    fn configure(
        &mut self,
        call: &Call,
        kind: i8,
        name: &str,
        check_only: bool,
        plan: impl FnOnce(&[(String, String)]) -> Result<Vec<(String, String)>, Refusal>,
    ) -> Result<(), Refusal> {
        match kind {
            OF_TOPIC => {}
            OF_SERVER | OF_GROUP | group_settings::COPIED => {
                let copying = kind == group_settings::COPIED;
                if copying && (self.settings.follower.is_none() || !self.pass(call).is_migration()) {
                    return Err((Error::InvalidRequest, "Only a running migration can copy settings.".into()));
                }
                let kind = if copying { OF_GROUP } else { kind };
                let pass = self.pass(call);
                let allowed = if kind == OF_SERVER {
                    pass.cluster(Action::AlterConfigs)
                } else {
                    pass.group(Action::AlterConfigs, name)
                };
                allowed.map_err(|e| (e, e.text().to_string()))?;
                if kind == OF_SERVER && !name.is_empty() && name != self.settings.node.to_string() {
                    return Err((Error::InvalidRequest, format!("There is no server {name}.")));
                }
                if kind == OF_GROUP && name.is_empty() {
                    return Err((Error::InvalidGroupId, Error::InvalidGroupId.text().into()));
                }
                let old = self.group_settings.current(kind, name);
                let incoming = plan(old)?;
                let prior = (kind == OF_GROUP).then(|| self.group_settings.source(name)).flatten();
                let (mut new, imported) = if copying {
                    self.group_settings.reconcile(name, incoming).map_err(|reason| (Error::InvalidConfig, reason))?
                } else {
                    (incoming, None)
                };
                let source = if copying { imported.as_ref() } else { prior };
                new.sort_unstable();
                self.group_settings
                    .check(&self.settings.group_config, kind, name, &new)
                    .map_err(|reason| (Error::InvalidConfig, reason))?;
                if kind == OF_SERVER
                    && new.iter().any(|(key, v)| {
                        key == "num.partitions" && v.parse::<u32>().unwrap() > self.settings.most_partitions
                    })
                {
                    return Err((Error::InvalidConfig, "The partition count exceeds the server limit.".into()));
                }
                if (old != new || prior != source) && !check_only {
                    let mut w = crate::protocol::wire::Writer::default();
                    group_settings::write(&mut w, kind, name, &new, source);
                    if !self.record(&w.buf) {
                        return Err((Error::InvalidRequest, "The settings do not fit in a journal entry.".into()));
                    }
                }
                return Ok(());
            }
            n => return Err((Error::InvalidRequest, format!("Nothing of type {n} has settings here."))),
        }
        let topic = self.pass(call).check(Action::AlterConfigs, name, self.topics.find(name, Uuid::ZERO));
        let topic = topic.map_err(|e| (e, e.text().to_string()))?;
        let (id, new) = (topic.id, plan(self.topics.configs(topic.id).map_or(&[], |c| &c[..]))?);
        if let Option::Some(problem) = new.iter().find_map(|(name, value)| check(name, value)) {
            return Err((Error::InvalidConfig, problem));
        }
        if !check_only {
            let configs = new.iter().map(|c| (c.0.as_str(), c.1.as_str())).collect();
            self.change(&Change::Configs { id, configs });
            let lag = self.topics.find(name, Uuid::ZERO).map_or(i64::MAX, |t| t.limits.lag());
            self.hurry(lag);
        }
        Ok(())
    }

    /// Replaces all settings at once, as older clients do.
    pub(super) fn alter_configs(&mut self, call: &Call, r: &AlterConfigsRequest<'_>, out: &mut Out) {
        use alter_configs_response::*;
        let mut results = Vec::new();
        let twice_there = twice(r.resources.iter().map(|x| (x.resource_type, x.resource_name)));
        for x in &r.resources {
            let new = |c: &alter_configs_request::AlterableConfig<'_>| Option::Some((c.name.into(), c.value?.into()));
            let result = self.configure(call, x.resource_type, x.resource_name, r.validate_only, |_| {
                if twice_there.contains(&(x.resource_type, x.resource_name)) {
                    return Err((Error::InvalidRequest, "The request names this resource twice.".into()));
                }
                providers(x.resource_type, x.configs.iter().map(|c| (c.name, c.value)))?;
                if x.resource_type != OF_TOPIC && x.configs.iter().any(|c| c.value.is_none()) {
                    return Err((Error::InvalidRequest, "Each setting needs a value.".into()));
                }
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
        self.reply_after(self.topics.last.max(self.group_settings.changed), call.from, answer, out);
    }

    pub(super) fn change_configs(&mut self, call: &Call, r: &IncrementalAlterConfigsRequest<'_>, out: &mut Out) {
        use incremental_alter_configs_response::*;
        let mut results = Vec::new();
        let twice_there = twice(r.resources.iter().map(|x| (x.resource_type, x.resource_name)));
        for x in &r.resources {
            let result = if twice_there.contains(&(x.resource_type, x.resource_name)) {
                Err((Error::InvalidRequest, "The request names this resource twice.".to_string()))
            } else {
                self.configure(call, x.resource_type, x.resource_name, r.validate_only, |old| {
                    providers(x.resource_type, x.configs.iter().map(|c| (c.name, c.value)))?;
                    let mut new = old.to_vec();
                    let twice = twice(x.configs.iter().map(|c| c.name));
                    for c in &x.configs {
                        if twice.contains(c.name) {
                            return Err((Error::InvalidRequest, format!("The request names {} twice.", c.name)));
                        }
                        let k = if x.resource_type == OF_TOPIC {
                            find(c.name).ok_or_else(|| {
                                (Error::InvalidConfig, format!("Unknown topic config name: {}", c.name))
                            })?
                        } else {
                            let k = group_settings::find(x.resource_type, c.name)
                                .ok_or_else(|| (Error::InvalidConfig, format!("Unknown setting {}.", c.name)))?;
                            if c.value.is_some_and(|v| v.len() > k.kind.broker_limit()) {
                                return Err((Error::InvalidConfig, format!("Value too long for {}.", c.name)));
                            }
                            if c.config_operation == 1 && c.value.is_some_and(|v| !v.is_empty()) {
                                return Err((Error::InvalidRequest, "Deleting a setting takes no value.".into()));
                            }
                            k
                        };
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
        self.reply_after(self.topics.last.max(self.group_settings.changed), call.from, answer, out);
    }
}

/// The settings the server acts on, read once and kept as numbers.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Limits {
    pub message: Option<u32>,
    pub retention_ms: i64,
    pub retention_bytes: i64,
    pub delete: bool,
    pub compact: bool,
    /// For a compacted topic: the share of new records that makes it worth it, and for how long they stay as they are at least and at most, and the
    /// marks of deleted keys.
    pub ratio: f64,
    pub least_lag: i64,
    pub most_lag: i64,
    pub marks: i64,
    pub stamp: bool,
    pub early: i64,
    pub late: i64,
}

impl Limits {
    /// How long a record may stay at most after a newer one with its key came.
    pub fn lag(&self) -> i64 {
        if self.compact { self.most_lag } else { i64::MAX }
    }

    pub fn new(set: &[(String, String)]) -> Limits {
        let value = |name: &str| {
            let own = set.iter().find(|s| s.0 == name).map(|s| s.1.as_str());
            own.unwrap_or_else(|| find(name).map_or(FOREVER, |k| k.default))
        };
        let number = |name: &str| value(name).parse::<i64>().unwrap_or(i64::MAX);
        let policy = |p: &str| value("cleanup.policy").split(',').any(|x| x.trim() == p);
        Limits {
            message: set.iter().find(|s| s.0 == "max.message.bytes").and_then(|s| s.1.parse().ok()),
            retention_ms: number("retention.ms"),
            retention_bytes: number("retention.bytes"),
            delete: policy("delete"),
            compact: policy("compact"),
            ratio: value("min.cleanable.dirty.ratio").parse().unwrap_or(0.5),
            least_lag: number("min.compaction.lag.ms"),
            most_lag: number("max.compaction.lag.ms"),
            marks: number("delete.retention.ms"),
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
        assert_eq!((l.retention_ms, l.message, l.delete, l.compact), (5, None, false, true));
    }
}
