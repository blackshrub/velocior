//! Changes on a running server and what remains after a power cut.
use crate::{
    files::End,
    world::{GUEST, HONEST, Role, World},
};
use velocior::{
    core::{configs::OF_SERVER, group_settings::OF_GROUP},
    protocol::{error::Error, messages::*, request::hear},
};

const MIN: &str = "group.min.session.timeout.ms";
const MAX: &str = "group.max.session.timeout.ms";
const SIZE: &str = "group.consumer.max.size";
const BEAT: &str = "group.consumer.heartbeat.interval.ms";
const ASSIGN: &str = "consumer.assignment.interval.ms";

fn change<'a>(
    resource_type: i8,
    resource_name: &'a str,
    set: &[(&'a str, Option<&'a str>)],
) -> IncrementalAlterConfigsRequest<'a> {
    use incremental_alter_configs_request::*;
    let configs = set
        .iter()
        .map(|&(name, value)| AlterableConfig { name, config_operation: i8::from(value.is_none()), value })
        .collect();
    let resources = vec![AlterConfigsResource { resource_type, resource_name, configs }];
    IncrementalAlterConfigsRequest { resources, ..Default::default() }
}

fn code(answer: &[u8]) -> i16 {
    hear::<IncrementalAlterConfigsResponse<'_>>(answer, 0).unwrap().1.responses[0].error_code
}

fn read<'a>(kind: i8, name: &'a str, key: &'a str) -> DescribeConfigsRequest<'a> {
    let resources = vec![describe_configs_request::DescribeConfigsResource {
        resource_type: kind,
        resource_name: name,
        configuration_keys: Some(vec![key]),
    }];
    DescribeConfigsRequest { resources, include_synonyms: true, ..Default::default() }
}

fn expect(w: &mut World, kind: i8, name: &str, key: &str, expected: &str, source: i8) {
    let bytes = w.ask(&read(kind, name, key), 4);
    let r = hear::<DescribeConfigsResponse<'_>>(&bytes, 4).unwrap().1;
    let result = &r.results[0];
    assert_eq!(result.error_code, 0, "{result:?}");
    assert_eq!(result.configs.len(), 1);
    let c = &result.configs[0];
    assert_eq!((c.name, c.value, c.config_source, c.read_only), (key, Some(expected), source, false));
    assert_eq!((c.synonyms[0].value, c.synonyms[0].source), (Some(expected), source));
}

#[test]
fn a_group_setting_is_visible_only_after_it_is_safe() {
    let mut w = World::new(48);
    w.settings.durable = true;
    w.settings.group_config = vec![(MIN.into(), "3000".into())];
    w.first_start();
    let line = w.connect(HONEST);
    let update = change(OF_SERVER, "", &[(MIN, Some("300"))]);
    w.hold(Role::Writer, true);
    let n = w.send_on(line, &update, 0);
    while w.turn() {}
    expect(&mut w, OF_SERVER, "1", MIN, "3000", 4);
    assert!(!w.given.contains_key(&n));
    w.hold(Role::Writer, false);
    assert_eq!(code(&w.hear(n)), 0);
    let check = w.send_on(line, &read(OF_SERVER, "1", MIN), 4);
    let bytes = w.hear(check);
    let r = hear::<DescribeConfigsResponse<'_>>(&bytes, 4).unwrap().1;
    assert_eq!(r.results[0].configs[0].value, Some("300"));
    assert_eq!(code(&w.ask(&change(OF_SERVER, "1", &[(MIN, Some("600"))]), 0)), 0);
    assert_eq!(code(&w.ask(&change(OF_GROUP, "g", &[(ASSIGN, Some("777"))]), 0)), 0);
    w.end_with(End::Power);
    w.start(true);
    expect(&mut w, OF_SERVER, "1", MIN, "600", 2);
    expect(&mut w, OF_GROUP, "g", ASSIGN, "777", 8);
    expect(&mut w, OF_GROUP, "h", ASSIGN, "1000", 5);
    assert_eq!(code(&w.ask(&change(OF_SERVER, "1", &[(MIN, None)]), 0)), 0);
    expect(&mut w, OF_SERVER, "1", MIN, "300", 3);
    assert_eq!(code(&w.ask(&change(OF_GROUP, "g", &[(ASSIGN, None)]), 0)), 0);
    w.end_with(End::Kill);
    w.start(true);
    expect(&mut w, OF_GROUP, "g", ASSIGN, "1000", 5);
}

#[test]
fn wrong_group_settings_leave_the_old_values_alone() {
    let mut w = World::new(184);
    w.settings.admins = vec!["admin".into()];
    w.first_start();
    let mut valid = change(OF_SERVER, "1", &[(MIN, Some("100")), (MAX, Some("900"))]);
    valid.validate_only = true;
    assert_eq!(code(&w.ask(&valid, 0)), 0);
    expect(&mut w, OF_SERVER, "1", MIN, "6000", 5);
    valid.validate_only = false;
    assert_eq!(code(&w.ask(&valid, 0)), 0);
    for set in [
        vec![(MIN, Some("200")), (MAX, Some("150"))],
        vec![(MIN, Some("1000"))],
        vec![(MIN, Some("-1"))],
        vec![(MIN, None)],
        vec![(MIN, Some("1")), (SIZE, Some("0"))],
        vec![(MIN, Some("1")), ("unknown", None)],
        vec![(MIN, Some("1")), (MIN, Some("2"))],
    ] {
        assert_ne!(code(&w.ask(&change(OF_SERVER, "1", &set), 0)), 0);
        expect(&mut w, OF_SERVER, "1", MIN, "100", 2);
        expect(&mut w, OF_SERVER, "1", MAX, "900", 2);
    }
    assert_ne!(code(&w.ask(&change(OF_SERVER, "2", &[(SIZE, Some("5"))]), 0)), 0);
    for (kind, name, key, error) in
        [(OF_SERVER, "", MIN, Error::ClusterNotAllowed), (OF_GROUP, "g", ASSIGN, Error::GroupNotAllowed)]
    {
        let n = w.send_from(GUEST, &change(kind, name, &[(key, Some("450"))]), 0);
        assert_eq!(code(&w.hear(n)), error.code());
        let n = w.send_from(GUEST, &read(kind, name, key), 4);
        let bytes = w.hear(n);
        let r = hear::<DescribeConfigsResponse<'_>>(&bytes, 4).unwrap().1;
        assert_eq!(r.results[0].error_code, error.code());
        assert!(r.results[0].configs.is_empty());
    }
}

fn beat(w: &mut World, member_id: &str, member_epoch: i32) -> (i16, i32, i32) {
    let request = ConsumerGroupHeartbeatRequest {
        group_id: "g",
        member_id,
        member_epoch,
        rebalance_timeout_ms: 60_000,
        subscribed_topic_names: (member_epoch == 0).then(Vec::new),
        topic_partitions: (member_epoch == 0).then(Vec::new),
        ..Default::default()
    };
    let bytes = w.ask(&request, 1);
    let r = hear::<ConsumerGroupHeartbeatResponse<'_>>(&bytes, 1).unwrap().1;
    (r.error_code, r.member_epoch, r.heartbeat_interval_ms)
}

#[test]
fn a_live_consumer_keeps_its_place_and_gets_the_new_interval() {
    let mut w = World::new(87);
    w.first_start();
    let (error, epoch, interval) = beat(&mut w, "one", 0);
    assert_eq!((error, interval), (0, 5000));
    let settings = [(BEAT, Some("7000")), (SIZE, Some("1"))];
    assert_eq!(code(&w.ask(&change(OF_SERVER, "", &settings), 0)), 0);
    assert_eq!(beat(&mut w, "two", 0).0, Error::GroupMaxSizeReached.code());
    assert_eq!(beat(&mut w, "one", epoch), (0, epoch, 7000));
    assert_eq!(code(&w.ask(&change(OF_SERVER, "", &[(SIZE, None)]), 0)), 0);
    assert_eq!(code(&w.ask(&change(OF_GROUP, "g", &[(ASSIGN, Some("2600"))]), 0)), 0);
    let (error, same, next) = beat(&mut w, "two", 0);
    assert_eq!((error, same), (0, epoch));
    assert!((1..=2600).contains(&next), "{next}");
    w.pass(2601);
    assert_eq!(beat(&mut w, "two", same), (0, epoch + 1, 7000));
}

#[test]
fn even_one_group_can_make_a_broker_change_invalid() {
    const SESSION: &str = "consumer.session.timeout.ms";
    const HEARTBEAT: &str = "consumer.heartbeat.interval.ms";
    let mut w = World::new(414);
    w.settings.durable = true;
    w.first_start();
    let set = |w: &mut World, name: &str, key: &str, v| {
        code(&w.ask(&change(if name.is_empty() { OF_SERVER } else { OF_GROUP }, name, &[(key, v)]), 0))
    };
    for name in ["g", "h"] {
        assert_eq!(set(&mut w, name, SESSION, Some("9000")), 0);
    }
    let invalid = Error::InvalidConfig.code();
    assert_eq!(set(&mut w, "g", HEARTBEAT, Some("9500")), invalid);
    assert_eq!(set(&mut w, "g", HEARTBEAT, Some("6000")), 0);
    assert_eq!(set(&mut w, "", BEAT, Some("9500")), invalid);
    expect(&mut w, OF_GROUP, "g", HEARTBEAT, "6000", 8);
    expect(&mut w, OF_GROUP, "h", HEARTBEAT, "5000", 5);
    assert_eq!(set(&mut w, "h", SESSION, None), 0);
    assert_eq!(set(&mut w, "", BEAT, Some("9500")), 0);
    assert_eq!(beat(&mut w, "one", 0).2, 6000);
    w.end_with(End::Power);
    w.start(true);
    assert_eq!(set(&mut w, "g", HEARTBEAT, None), invalid);
    assert_eq!(set(&mut w, "", "group.consumer.min.heartbeat.interval.ms", Some("6500")), invalid);
    assert_eq!(set(&mut w, "g", SESSION, Some("50000")), 0);
    assert_eq!(set(&mut w, "", "group.consumer.session.timeout.ms", Some("5000")), invalid);
    assert_eq!(set(&mut w, "g", HEARTBEAT, None), 0);
    expect(&mut w, OF_GROUP, "g", HEARTBEAT, "9500", 3);
}

#[test]
fn a_provider_request_never_echoes_the_file_or_its_contents() {
    let mut w = World::new(39);
    w.first_start();
    let set = [
        ("config.providers", Some("file")),
        ("config.providers.file.class", Some("org.apache.kafka.common.config.provider.FileConfigProvider")),
        (MIN, Some("${file:/private/location:secret}")),
    ];
    let answer = w.ask(&change(OF_SERVER, "", &set), 0);
    let r = hear::<IncrementalAlterConfigsResponse<'_>>(&answer, 0).unwrap().1;
    assert_eq!(r.responses[0].error_code, Error::InvalidRequest.code());
    let message = r.responses[0].error_message.unwrap();
    assert!(!message.contains("/private") && !message.contains("secret"));
    expect(&mut w, OF_SERVER, "1", MIN, "6000", 5);
}

#[test]
fn a_protocol_change_affects_new_clients_and_keeps_live_members() {
    let mut w = World::new(97);
    w.first_start();
    let (error, epoch, _) = beat(&mut w, "one", 0);
    assert_eq!(error, 0);
    let key = "group.coordinator.rebalance.protocols";
    for (v, enabled) in [(Some("classic"), false), (None, true)] {
        assert_eq!(code(&w.ask(&change(OF_SERVER, "1", &[(key, v)]), 0)), 0);
        let bytes = w.ask(&ApiVersionsRequest::default(), 0);
        let r = hear::<ApiVersionsResponse<'_>>(&bytes, 0).unwrap().1;
        assert_eq!(r.api_keys.iter().any(|api| api.api_key == 68), enabled);
        assert_eq!(beat(&mut w, "one", epoch).0, 0);
        assert_eq!(beat(&mut w, "two", 0).0, if enabled { 0 } else { Error::UnsupportedVersion.code() });
    }
}

#[test]
fn a_full_classic_group_allows_replacement_but_not_an_unused_invitation() {
    use join_group_request::JoinGroupRequestProtocol;
    let mut w = World::new(56);
    w.settings.group_config = vec![("group.max.size".into(), "1".into())];
    w.first_start();
    let join = |w: &mut World, member_id, group_instance_id| {
        let r = JoinGroupRequest {
            group_id: "g",
            member_id,
            group_instance_id,
            session_timeout_ms: 6000,
            rebalance_timeout_ms: 6000,
            protocol_type: "consumer",
            protocols: vec![JoinGroupRequestProtocol { name: "range", metadata: b"" }],
            ..Default::default()
        };
        w.ask(&r, 5)
    };
    fn answer(bytes: &[u8]) -> JoinGroupResponse<'_> {
        hear(bytes, 5).unwrap().1
    }
    let invitation = join(&mut w, "", None);
    let invited = answer(&invitation);
    assert_eq!(invited.error_code, Error::MemberIdRequired.code());
    assert_eq!(answer(&join(&mut w, "", Some("worker"))).error_code, 0);
    assert_eq!(answer(&join(&mut w, invited.member_id, None)).error_code, Error::GroupMaxSizeReached.code());
    assert_eq!(answer(&join(&mut w, "", Some("worker"))).error_code, 0);
    w.audit();
}

#[test]
fn a_list_names_only_groups_with_settings_of_their_own() {
    let mut w = World::new(664);
    w.settings.admins = vec!["admin".into()];
    w.first_start();
    let list = |w: &mut World, version, types: &[i8], error| {
        let bytes = w.ask(&ListConfigResourcesRequest { resource_types: types.to_vec() }, version);
        let r = hear::<ListConfigResourcesResponse<'_>>(&bytes, version).unwrap().1;
        assert_eq!(r.error_code, error);
        r.config_resources
            .iter()
            .map(|c| {
                assert_eq!(c.resource_type, OF_GROUP);
                c.resource_name.to_string()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(code(&w.ask(&change(OF_SERVER, "", &[(MIN, Some("500"))]), 0)), 0);
    assert!(list(&mut w, 1, &[OF_GROUP], 0).is_empty());
    let groups: Vec<_> = (0..258).map(|i| format!("g-{i:03}")).collect();
    for name in &groups {
        assert_eq!(code(&w.ask(&change(OF_GROUP, name, &[(ASSIGN, Some("333"))]), 0)), 0);
    }
    assert!(list(&mut w, 0, &[], 0).is_empty());
    assert!(list(&mut w, 1, &[16], 0).is_empty());
    assert!(list(&mut w, 1, &[OF_GROUP, 77], Error::UnsupportedVersion.code()).is_empty());
    assert_eq!(list(&mut w, 1, &[16, OF_GROUP, OF_GROUP], 0), groups);
    let n = w.send_from(GUEST, &ListConfigResourcesRequest::default(), 1);
    let bytes = w.hear(n);
    let r = hear::<ListConfigResourcesResponse<'_>>(&bytes, 1).unwrap().1;
    assert_eq!(r.error_code, Error::ClusterNotAllowed.code());
    assert!(r.config_resources.is_empty());
    assert_eq!(code(&w.ask(&change(OF_GROUP, &groups[0], &[(ASSIGN, None)]), 0)), 0);
    w.end_with(End::Power);
    w.start(true);
    assert_eq!(list(&mut w, 1, &[OF_GROUP], 0), groups[1..]);
}

#[test]
fn an_unfiltered_list_includes_the_broker_its_logger_groups_and_topics() {
    use create_topics_request::CreatableTopic;
    let mut w = World::new(229);
    w.settings.node = 7;
    w.first_start();
    let topic = CreatableTopic { name: "events", num_partitions: 1, replication_factor: 1, ..Default::default() };
    let create = CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() };
    let bytes = w.ask(&create, 5);
    assert_eq!(hear::<CreateTopicsResponse>(&bytes, 5).unwrap().1.topics[0].error_code, 0);
    assert_eq!(code(&w.ask(&change(OF_GROUP, "g", &[(ASSIGN, Some("300"))]), 0)), 0);
    for resource_types in [vec![], vec![2, 4, 8, 16, 32], vec![8, 2, 8]] {
        let ask = ListConfigResourcesRequest { resource_types };
        let bytes = w.ask(&ask, 1);
        let r = hear::<ListConfigResourcesResponse>(&bytes, 1).unwrap().1;
        assert_eq!(r.error_code, 0);
        let got: Vec<_> = r.config_resources.iter().map(|c| (c.resource_type, c.resource_name)).collect();
        let expected = [(32, "g"), (8, "7"), (4, "7"), (2, "events")];
        let wanted = |(k, _): &(i8, &str)| ask.resource_types.is_empty() || ask.resource_types.contains(k);
        assert_eq!(got, expected.into_iter().filter(wanted).collect::<Vec<_>>());
    }
}

#[test]
fn broker_defaults_are_durable_and_a_topic_can_override_them() {
    use velocior::core::configs::OF_TOPIC;
    let mut w = World::new(48);
    w.settings.durable = true;
    w.settings.partitions = 2;
    w.settings.auto_create = true;
    w.settings.most = Some(2_000_000_000);
    w.first_start();
    let line = w.connect(HONEST);
    let keys = ["num.partitions", "auto.create.topics.enable", "message.max.bytes", "velocior.max.log.bytes"];
    let saved = [("3", 3), ("false", 3), ("150", 3), ("1000000000", 3)];
    let boot = [("2", 4), ("true", 4), ("1048588", 5), ("2000000000", 4)];
    let verify = |w: &mut World, data| {
        for (key, (v, from)) in keys.into_iter().zip(data) {
            expect(w, OF_SERVER, "1", key, v, from);
        }
    };
    let set: Vec<_> = keys.into_iter().zip(saved.map(|(v, _)| Some(v))).collect();
    let mut request = change(OF_SERVER, "", &set);
    request.validate_only = true;
    assert_eq!(code(&w.ask(&request, 0)), 0);
    verify(&mut w, boot);
    request.validate_only = false;
    w.hold(Role::Writer, true);
    let pending = w.send_on(line, &request, 0);
    while w.turn() {}
    assert!(!w.given.contains_key(&pending));
    verify(&mut w, boot);
    w.hold(Role::Writer, false);
    assert_eq!(code(&w.hear(pending)), 0);
    verify(&mut w, saved);
    let update = change(OF_SERVER, "1", &[(keys[2], Some("128")), (keys[3], Some("-1"))]);
    assert_eq!(code(&w.ask(&update, 0)), 0);
    let t = create_topics_request::CreatableTopic {
        name: "a",
        num_partitions: -1,
        replication_factor: 1,
        ..Default::default()
    };
    let bytes = w.ask(&CreateTopicsRequest { topics: vec![t], ..Default::default() }, 5);
    let r = hear::<CreateTopicsResponse<'_>>(&bytes, 5).unwrap().1;
    let topic = &r.topics[0];
    assert_eq!((topic.error_code, topic.num_partitions), (0, 3));
    let size = "max.message.bytes";
    let config = topic.configs.as_ref().unwrap();
    for (key, value) in [("compaction.strategy", "offset"), ("compaction.strategy.header", "version")] {
        assert!(!config.iter().any(|c| c.name == key), "{key}");
        expect(&mut w, OF_TOPIC, "a", key, value, 5);
    }
    let c = config.iter().find(|c| c.name == size).unwrap();
    assert_eq!((c.value, c.config_source), (Some("128"), 2));
    w.end_with(End::Power);
    w.start(true);
    verify(&mut w, [saved[0], saved[1], ("128", 2), ("-1", 2)]);
    expect(&mut w, OF_TOPIC, "a", size, "128", 2);
    assert_eq!(code(&w.ask(&change(OF_TOPIC, "a", &[(size, Some("512"))]), 0)), 0);
    expect(&mut w, OF_TOPIC, "a", size, "512", 1);
    assert_eq!(code(&w.ask(&change(OF_SERVER, "1", &[(keys[2], None), (keys[3], None)]), 0)), 0);
    verify(&mut w, saved);
    expect(&mut w, OF_TOPIC, "a", size, "512", 1);
    assert_eq!(code(&w.ask(&change(OF_TOPIC, "a", &[(size, None)]), 0)), 0);
    expect(&mut w, OF_TOPIC, "a", size, "150", 3);
    assert_eq!(code(&w.ask(&change(OF_SERVER, "", &keys.map(|k| (k, None))), 0)), 0);
    w.end_with(End::Kill);
    w.start(true);
    verify(&mut w, boot);
    expect(&mut w, OF_TOPIC, "a", size, "1048588", 5);
}

#[test]
fn bad_broker_defaults_leave_the_whole_resource_unchanged() {
    let mut w = World::new(141);
    w.settings.auto_create = true;
    w.settings.most_partitions = 1000;
    w.first_start();
    for (key, value) in [
        ("num.partitions", "0"),
        ("num.partitions", "1001"),
        ("num.partitions", "100001"),
        ("message.max.bytes", "0"),
        ("message.max.bytes", "2147483648"),
        ("velocior.max.log.bytes", "-2"),
        ("velocior.max.log.bytes", "999999999"),
        ("velocior.max.log.bytes", "9223372036854775808"),
        ("auto.create.topics.enable", "yes"),
    ] {
        let mut set = vec![(key, Some(value))];
        if key != "auto.create.topics.enable" {
            set.push(("auto.create.topics.enable", Some("false")));
        }
        assert_eq!(code(&w.ask(&change(OF_SERVER, "1", &set), 0)), Error::InvalidConfig.code(), "{key}={value}");
        expect(&mut w, OF_SERVER, "1", "auto.create.topics.enable", "true", 4);
    }
}

#[test]
fn compaction_order_inherits_the_broker_settings_even_after_a_power_cut() {
    use velocior::core::configs::OF_TOPIC;
    let mut w = World::new(212);
    w.settings.durable = true;
    w.first_start();
    let (strategy, header) = ("compaction.strategy", "compaction.strategy.header");
    let (base, field) = ("log.cleaner.compaction.strategy", "log.cleaner.compaction.strategy.header");
    let set = change(OF_SERVER, "", &[(base, Some("header")), (field, Some("rev"))]);
    assert_eq!(code(&w.ask(&set, 0)), 0);
    let t = create_topics_request::CreatableTopic {
        name: "a",
        num_partitions: 1,
        replication_factor: 1,
        ..Default::default()
    };
    let bytes = w.ask(&CreateTopicsRequest { topics: vec![t], ..Default::default() }, 5);
    let r = hear::<CreateTopicsResponse<'_>>(&bytes, 5).unwrap().1;
    let config = r.topics[0].configs.as_ref().unwrap();
    for (key, v) in [(strategy, "header"), (header, "rev")] {
        let c = config.iter().find(|c| c.name == key).unwrap();
        assert_eq!((c.value, c.config_source), (Some(v), 3));
    }
    let update = change(OF_TOPIC, "a", &[(strategy, Some("timestamp"))]);
    assert_eq!(code(&w.ask(&update, 0)), 0);
    let bad = change(OF_SERVER, "", &[(base, Some("offset")), (field, Some(""))]);
    assert_eq!(code(&w.ask(&bad, 0)), Error::InvalidConfig.code());
    let bad = change(OF_TOPIC, "a", &[(strategy, Some("unknown")), (header, Some("x"))]);
    assert_eq!(code(&w.ask(&bad, 0)), Error::InvalidConfig.code());
    w.end_with(End::Power);
    w.start(true);
    expect(&mut w, OF_TOPIC, "a", strategy, "timestamp", 1);
    expect(&mut w, OF_TOPIC, "a", header, "rev", 3);
    assert_eq!(code(&w.ask(&change(OF_TOPIC, "a", &[(strategy, None)]), 0)), 0);
    expect(&mut w, OF_TOPIC, "a", strategy, "header", 3);
    assert_eq!(code(&w.ask(&change(OF_SERVER, "1", &[(field, Some("sequence"))]), 0)), 0);
    expect(&mut w, OF_TOPIC, "a", header, "sequence", 2);
    // The limit is in bytes, and the same on the broker and the topic.
    let name = "é".repeat(512);
    for (kind, resource, key, source) in [(OF_SERVER, "1", field, 2), (OF_TOPIC, "a", header, 1)] {
        assert_eq!(code(&w.ask(&change(kind, resource, &[(key, Some(&name))]), 0)), 0);
        let too_long = format!("{name}a");
        let invalid = change(kind, resource, &[(key, Some(&too_long))]);
        assert_eq!(code(&w.ask(&invalid, 0)), Error::InvalidConfig.code());
        w.end_with(End::Power);
        w.start(true);
        expect(&mut w, OF_TOPIC, "a", header, &name, source);
    }
}
