//! The Kafka protocol: messages, headers, record batches and error codes.
pub mod batch;
pub mod codec;
pub mod error;
pub mod messages;
pub mod operation;
pub mod pieces;
pub mod request;
pub mod wire;

pub(crate) const GROUP_METADATA: &str = "__consumer_offsets";
pub(crate) const INTERNAL: [&str; 3] = [GROUP_METADATA, "__transaction_state", "__share_group_state"];

#[cfg(test)]
mod tests {
    use super::wire::{Message, Reader, Writer};
    use super::*;

    fn again<'a, M: Message<'a> + PartialEq + std::fmt::Debug>(name: &str, v: i16, bytes: &'a [u8]) {
        let mut r = Reader::new(bytes);
        let m = M::decode(&mut r, v).unwrap_or_else(|_| panic!("{name} version {v} cannot be read"));
        assert_eq!(r.left(), 0, "{name} version {v} leaves bytes behind");
        let mut w = Writer::default();
        m.encode(&mut w, v);
        assert_eq!(w.buf, bytes, "{name} version {v} is written differently: {m:?}");
        // Cut off anywhere it is refused, never a crash.
        (0..bytes.len()).for_each(|n| {
            assert!(M::decode(&mut Reader::new(&bytes[..n]), v).is_err(), "{name} version {v} cut at {n}")
        });
    }

    /// `protocol/vectors.bin` was written by Kafka's own library, see `protocol/check/Vectors.java`.
    #[test]
    fn every_message_matches_kafka_byte_for_byte() {
        let all = include_bytes!("../../protocol/vectors.bin");
        let (mut r, mut count) = (Reader::new(all), 0);
        while r.left() > 0 {
            let (name, v) = (r.str(false).unwrap(), r.i16().unwrap());
            let bytes = r.bytes(false).unwrap();
            macro_rules! find { ($($m:ident),*) => { match name { $(stringify!($m) => again::<messages::$m>(name, v, bytes),)* _ => panic!("{name} is unknown") } }; }
            crate::every_message!(find);
            count += 1;
        }
        assert!(count > 1900);
    }
}
