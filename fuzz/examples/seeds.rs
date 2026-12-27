//! Writes the start material for the target `requests`: every request that Kafka's own library wrote into `protocol/vectors.bin`. With the word
//! `batches` it writes that of the target `batches`, which we build ourselves: there are none in that file.
use velocior::protocol::batch::{self, COVERED};
use velocior::protocol::messages::{self, APIS};
use velocior::protocol::wire::{Message, Reader};

/// A batch with a record taken out, one with each compression, and one with the same time for all records.
fn batches() {
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/corpus/batches");
    std::fs::create_dir_all(folder).unwrap();
    let own = batch::build(&[(100, b"key", b"one"), (90, b"", b"two"), (250, b"key", &[7; 300])], 7, 0, 5);
    let mut all = vec![batch::thin(&own, |offset| offset != 1)];
    for attributes in [0, 1, 2, 3, 4, 8] {
        let mut b = own.clone();
        b[22] = attributes;
        let crc = crc32c::crc32c(&b[COVERED..]);
        b[17..21].copy_from_slice(&crc.to_be_bytes());
        all.push(b);
    }
    for (i, b) in all.iter().enumerate() {
        std::fs::write(format!("{folder}/{i}"), b).unwrap();
    }
    println!("{} batches in {folder}", all.len());
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("batches") {
        return batches();
    }
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/corpus/requests");
    std::fs::create_dir_all(folder).unwrap();
    let (mut r, mut count) = (Reader::new(include_bytes!("../../protocol/vectors.bin")), 0);
    while r.left() > 0 {
        let (name, v, body) = (r.str(false).unwrap(), r.i16().unwrap(), r.bytes(false).unwrap());
        macro_rules! key { ($($m:ident),*) => { match name { $(stringify!($m) if <messages::$m as Message>::REQUEST => <messages::$m as Message>::KEY,)* _ => continue } }; }
        let key = velocior::every_message!(key);
        let Some(api) = APIS.iter().position(|a| a.0 == key && (a.2..=a.3).contains(&v)) else { continue };
        let seed = [&[api as u8, (v - APIS[api].2) as u8], body].concat();
        std::fs::write(format!("{folder}/{name}-{v}-{count}"), seed).unwrap();
        count += 1;
    }
    println!("{count} requests in {folder}");
}
