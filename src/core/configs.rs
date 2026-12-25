//! Topic settings: the names Kafka knows, their defaults, and which values are allowed.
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
}

impl Kind {
    /// The number the protocol uses for the type.
    pub fn code(self) -> i8 {
        match self {
            Bool => 1,
            OneOf(_) => 2,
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

pub fn find(name: &str) -> Option<&'static Known> {
    TOPIC.iter().find(|k| k.name == name)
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
