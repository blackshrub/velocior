//! Writes the start material for the target `requests`: every request that Kafka's own library wrote into `protocol/vectors.bin`.
use velocior::protocol::messages::{self, APIS};
use velocior::protocol::wire::{Message, Reader};

fn main() {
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
