//! What a start owes the compacted records. The stories of `archive::compact` have the rest.
use crate::{
    files::{self, End},
    world::World,
};
use std::path::Path;
use velocior::{
    protocol::{
        batch,
        messages::{create_topics_request::*, produce_request::*, *},
        request::hear,
        wire::Records,
    },
    server::files::Files,
};

/// The keys "0" to "4" again and again, with other values.
fn store(w: &mut World, n: u8) {
    let keys: Vec<_> = (0..5).map(|k| [b'0' + k]).collect();
    let value = [n; 3000];
    let records: Vec<_> = keys.iter().map(|key| (w.now.wall, &key[..], &value[..])).collect();
    let all = batch::build(&records, -1, -1, -1);
    let partition_data = vec![PartitionProduceData { index: 0, records: Records::Here(&all) }];
    let topic_data = vec![TopicProduceData { name: "keys", partition_data, ..Default::default() }];
    let bytes = w.ask(&ProduceRequest { acks: -1, timeout_ms: 1000, topic_data, ..Default::default() }, 7);
    assert_eq!(hear::<ProduceResponse<'_>>(&bytes, 7).unwrap().1.responses[0].partition_responses[0].error_code, 0);
}

/// A server that is killed right after it has named a new list may leave a name that only the system has. The next one goes on from that list and removes
/// what it does not name, and then a power cut must not bring back the list before it.
#[test]
fn the_name_of_the_list_is_certain_after_a_start() {
    let (list, mut count) = (Path::new("/data/log/compact.list"), 0);
    for mut w in (1..60).map(|seed| World::new(seed).without_most()) {
        w.change(true);
        w.start(true);
        // It may have drawn others by itself.
        if !w.durable() {
            continue;
        }
        w.compacts = true;
        let text = |name, value| CreatableTopicConfig { name, value: Some(value) };
        let configs = vec![text("cleanup.policy", "compact"), text("min.cleanable.dirty.ratio", "0")];
        let topic =
            CreatableTopic { name: "keys", num_partitions: 1, replication_factor: 1, configs, ..Default::default() };
        w.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5);
        for n in 0..200 {
            store(&mut w, n);
            if n % 20 == 19 {
                w.pass(11_000);
                while w.turn() {}
            }
        }
        w.end_with(End::Kill);
        w.model.restart();
        if !w.model.names().iter().any(|p| p == list) {
            continue;
        }
        let (disk, before) = (files::Disk(w.model.clone()), list.with_extension("new"));
        disk.rename(list, &before).unwrap();
        disk.sync_folder(Path::new("/data/log")).unwrap();
        disk.rename(&before, list).unwrap();

        w.change(false);
        w.start(true);
        if w.durable() {
            continue;
        }
        w.end_with(End::Power);
        w.model.restart();
        assert!(w.model.names().iter().any(|p| p == list), "the name of the list is gone");
        w.start(true);
        count += 1;
    }
    assert!(count >= 10, "only {count} times there was a list, and the next server promised less");
}
