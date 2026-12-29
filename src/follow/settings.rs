//! What is set on a topic of the source is set here too, before its first record comes: nothing is deleted here that is kept there.
use super::{link::Link, *};
use crate::core::configs::{Known, OF_TOPIC, SET, TOPIC, check};
use crate::core::group_settings::{COPIED, GROUP, OF_GROUP};
use std::collections::BTreeSet;

/// By name.
pub type Set = BTreeMap<String, String>;

/// They decide what is deleted. A value that the source has for all its topics counts as set, if topics here begin with another one.
const DELETE: [&str; 5] =
    ["cleanup.policy", "retention.bytes", "retention.ms", "compaction.strategy", "compaction.strategy.header"];

/// What is set on these topics, or the error of a topic that does not say it.
pub fn read(link: &mut Link, names: &[&str], source: bool) -> io::Result<HashMap<String, Result<Set, i16>>> {
    read_kind(link, OF_TOPIC, names, source)
}

fn read_kind(link: &mut Link, kind: i8, names: &[&str], source: bool) -> io::Result<HashMap<String, Result<Set, i16>>> {
    use describe_configs_request::*;
    let (mut all, mut buf) = (HashMap::new(), Vec::new());
    for names in names.chunks(100) {
        let resources = names.iter().map(|resource_name| DescribeConfigsResource {
            resource_type: kind,
            resource_name,
            // An empty list would ask for nothing.
            configuration_keys: None,
        });
        link.say(&DescribeConfigsRequest { resources: resources.collect(), ..Default::default() }, DESCRIBE)?;
        let r: DescribeConfigsResponse<'_> = link.hear(&mut buf, DESCRIBE)?;
        for t in &r.results {
            if t.resource_type != kind {
                return Err(wrong("the source answered for a different kind of setting"));
            }
            if kind == OF_GROUP && t.configs.iter().any(|c| c.config_source == GROUP && c.value.is_none()) {
                return Err(wrong("the source withheld the value of a group setting"));
            }
            let set = t.configs.iter().filter_map(|c| {
                let other = |k: &Known| k.name == c.name && Some(k.default) != c.value;
                let counts = if kind == OF_GROUP {
                    c.config_source == GROUP
                } else {
                    c.config_source == SET || source && DELETE.contains(&c.name) && TOPIC.iter().any(other)
                };
                counts.then_some((c.name.to_string(), c.value?.to_string()))
            });
            all.insert(t.resource_name.into(), if t.error_code == 0 { Ok(set.collect()) } else { Err(t.error_code) });
        }
    }
    Ok(all)
}

/// The settings that this server takes, and what is wrong with each of the others.
pub fn fit(set: Set) -> (Set, Vec<(String, String)>) {
    let mut wrong = Vec::new();
    let mut fit = Set::new();
    for (name, value) in set {
        match check(&name, &value) {
            None => _ = fit.insert(name, value),
            Some(why) => wrong.push((name, why)),
        }
    }
    // Who does not understand what the source deletes must not delete anything.
    if wrong.iter().any(|w| DELETE.contains(&&w.0[..])) {
        fit.remove("cleanup.policy");
        fit.extend(["retention.bytes", "retention.ms"].map(|name| (name.into(), "-1".into())));
    } else if fit.get("cleanup.policy").is_some_and(|v| v.split(',').any(|s| s.trim() == "compact")) {
        // The destination broker may have a different default. Older sources always used offsets.
        if fit.entry("compaction.strategy".into()).or_insert_with(|| "offset".into()) == "header" {
            fit.entry("compaction.strategy.header".into()).or_insert_with(|| "version".into());
        }
    }
    (fit, wrong)
}

/// Makes of what is set on a topic here what should be. The error, if this server does not do it.
pub fn change(here: &mut Link, topic: &str, is: &Set, should: &Set) -> io::Result<i16> {
    use incremental_alter_configs_request::*;
    let (resource_type, resource_name) = (OF_TOPIC, topic);
    let new = should.iter().filter(|(name, value)| is.get(*name) != Some(value));
    let new = new.map(|(name, value)| AlterableConfig { name, config_operation: 0, value: Some(value) });
    let gone = is.keys().filter(|name| !should.contains_key(*name));
    let gone = gone.map(|name| AlterableConfig { name, config_operation: 1, value: None });
    let configs: Vec<_> = new.chain(gone).collect();
    if configs.is_empty() {
        return Ok(0);
    }
    let resources = vec![AlterConfigsResource { resource_type, resource_name, configs }];
    here.say(&IncrementalAlterConfigsRequest { resources, ..Default::default() }, ALTER)?;
    let mut buf = Vec::new();
    let r: IncrementalAlterConfigsResponse<'_> = here.hear(&mut buf, ALTER)?;
    match &r.responses[..] {
        [one] if one.resource_type == resource_type && one.resource_name == resource_name => Ok(one.error_code),
        _ => Err(wrong("the broker did not confirm the requested configuration change")),
    }
}

/// Groups with an explicit setting include ones with no members or committed positions.
fn listed(link: &mut Link) -> io::Result<BTreeSet<String>> {
    link.say(&ListConfigResourcesRequest { resource_types: vec![OF_GROUP] }, 1)?;
    let mut buf = Vec::new();
    let r: ListConfigResourcesResponse<'_> = link.hear(&mut buf, 1)?;
    if r.error_code == 31 {
        return Err(wrong("listing group settings requires DescribeConfigs on the cluster"));
    }
    if r.error_code != 0 {
        return Err(wrong(format!("cannot list group settings (error {})", r.error_code)));
    }
    r.config_resources
        .into_iter()
        .map(|item| {
            if item.resource_type != OF_GROUP || item.resource_name.is_empty() {
                return Err(wrong("the broker did not return a configured group"));
            }
            Ok(item.resource_name.to_string())
        })
        .collect()
}

/// Include local names so that a deletion of the last override is seen even after a restart.
/// The local broker replaces only what came from this cluster, in the same step as the check for conflicts.
pub fn groups(there: &mut Link, here: &mut Link, source: Option<&str>) -> io::Result<()> {
    use alter_configs_request::*;
    let remote = if source.is_some() { listed(there)? } else { BTreeSet::new() };
    let local = listed(here)?;
    let groups: Vec<_> = remote.union(&local).map(String::as_str).collect();
    let mut issue = None;
    for page in groups.chunks(100) {
        let names: Vec<_> = page.iter().copied().filter(|n| remote.contains(*n)).collect();
        let values = read_kind(there, OF_GROUP, &names, true)?;
        let mut resources = Vec::new();
        for &name in page {
            let mut configs = Vec::new();
            if let Some(cluster) = source {
                configs.push(AlterableConfig { name: "", value: Some(cluster) });
            }
            if remote.contains(name) {
                let Some(Ok(set)) = values.get(name) else {
                    issue = Some(wrong(format!("cannot read settings of group {name}")));
                    continue;
                };
                configs.extend(set.iter().map(|(k, v)| AlterableConfig { name: k, value: Some(v) }));
            }
            resources.push(AlterConfigsResource { resource_type: COPIED, resource_name: name, configs });
        }
        if resources.is_empty() {
            continue;
        }
        let change = AlterConfigsRequest { resources, validate_only: false };
        here.say(&change, 0)?;
        let mut buf = Vec::new();
        let r: AlterConfigsResponse<'_> = here.hear(&mut buf, 0)?;
        if r.responses.len() != change.resources.len() {
            return Err(wrong("missing group settings reply"));
        }
        for (result, sent) in r.responses.iter().zip(&change.resources) {
            if result.resource_type != COPIED || result.resource_name != sent.resource_name {
                return Err(wrong("the broker did not confirm the requested group"));
            }
            if result.error_code != 0 {
                issue = Some(wrong(format!(
                    "cannot apply settings of group {} (error {}): {}",
                    result.resource_name,
                    result.error_code,
                    result.error_message.unwrap_or("").trim_end_matches('.')
                )));
            }
        }
    }
    issue.map_or(Ok(()), Err)
}

#[test]
fn what_is_not_understood_deletes_nothing() {
    let set = |all: &[(&str, &str)]| all.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect::<Set>();
    let label = ("label.team", "sales");
    let (is, wrong) = fit(set(&[("cleanup.policy", "compact"), label, ("message.format.version", "3.0-IV1")]));
    assert_eq!((is, wrong.len()), (set(&[("cleanup.policy", "compact"), ("compaction.strategy", "offset"), label]), 1));
    let compact = ("cleanup.policy", "compact,delete");
    let (is, wrong) = fit(set(&[compact, ("compaction.strategy", "header")]));
    assert!(wrong.is_empty());
    assert_eq!(is["compaction.strategy.header"], "version");
    let (is, wrong) = fit(set(&[compact, ("compaction.strategy", "unknown")]));
    assert_eq!((is, wrong.len()), (set(&[("retention.bytes", "-1"), ("retention.ms", "-1")]), 1));
    // Kafka takes an empty list and keeps everything then.
    let (is, wrong) = fit(set(&[("cleanup.policy", ""), ("retention.ms", "5"), label]));
    assert_eq!((is, wrong.len()), (set(&[label, ("retention.bytes", "-1"), ("retention.ms", "-1")]), 1));
}
