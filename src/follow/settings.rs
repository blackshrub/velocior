//! What is set on a topic of the source is set here too, before its first record comes: nothing is deleted here that is kept there.
use super::{link::Link, *};
use crate::core::configs::{Known, OF_TOPIC, SET, TOPIC, check};

/// By name.
pub type Set = BTreeMap<String, String>;

/// They decide what is deleted. A value that the source has for all its topics counts as set, if topics here begin with another one.
const DELETE: [&str; 3] = ["cleanup.policy", "retention.bytes", "retention.ms"];

/// What is set on these topics, or the error of a topic that does not say it.
pub fn read(link: &mut Link, names: &[&str]) -> io::Result<HashMap<String, Result<Set, i16>>> {
    use describe_configs_request::*;
    let (mut all, mut buf) = (HashMap::new(), Vec::new());
    for names in names.chunks(100) {
        let resources = names.iter().map(|resource_name| DescribeConfigsResource {
            resource_type: OF_TOPIC,
            resource_name,
            // An empty list would ask for nothing.
            configuration_keys: None,
        });
        link.say(&DescribeConfigsRequest { resources: resources.collect(), ..Default::default() }, DESCRIBE)?;
        let r: DescribeConfigsResponse<'_> = link.hear(&mut buf, DESCRIBE)?;
        for t in &r.results {
            let set = t.configs.iter().filter_map(|c| {
                let other = |k: &Known| k.name == c.name && Some(k.default) != c.value;
                let counts = c.config_source == SET || DELETE.contains(&c.name) && TOPIC.iter().any(other);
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
        fit.extend(["retention.bytes", "retention.ms"].map(|name| (name.into(), "-1".into())));
    }
    (fit, wrong)
}

/// Makes of what is set on a topic here what should be. The error, if this server does not do it.
pub fn change(here: &mut Link, topic: &str, is: &Set, should: &Set) -> io::Result<i16> {
    use incremental_alter_configs_request::*;
    let new = should.iter().filter(|(name, value)| is.get(*name) != Some(value));
    let new = new.map(|(name, value)| AlterableConfig { name, config_operation: 0, value: Some(value) });
    let gone = is.keys().filter(|name| !should.contains_key(*name));
    let gone = gone.map(|name| AlterableConfig { name, config_operation: 1, value: None });
    let configs: Vec<_> = new.chain(gone).collect();
    if configs.is_empty() {
        return Ok(0);
    }
    let resources = vec![AlterConfigsResource { resource_type: OF_TOPIC, resource_name: topic, configs }];
    here.say(&IncrementalAlterConfigsRequest { resources, ..Default::default() }, ALTER)?;
    let mut buf = Vec::new();
    let r: IncrementalAlterConfigsResponse<'_> = here.hear(&mut buf, ALTER)?;
    Ok(r.responses.first().map_or(-1, |r| r.error_code))
}

#[test]
fn what_is_not_understood_deletes_nothing() {
    let set = |all: &[(&str, &str)]| all.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect::<Set>();
    let label = ("label.team", "sales");
    let (is, wrong) = fit(set(&[("cleanup.policy", "compact"), label, ("message.format.version", "3.0-IV1")]));
    assert_eq!((is, wrong.len()), (set(&[("cleanup.policy", "compact"), label]), 1));
    // Kafka takes an empty list and keeps everything then.
    let (is, wrong) = fit(set(&[("cleanup.policy", ""), ("retention.ms", "5"), label]));
    assert_eq!((is, wrong.len()), (set(&[label, ("retention.bytes", "-1"), ("retention.ms", "-1")]), 1));
}
