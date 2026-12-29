//! Everything that can happen to the state, apart from records. A change is written to the journal, applied to the state, and applied again
//! when the server starts. A snapshot is nothing else than a list of changes that leads to the same state.
use crate::protocol::wire::{Malformed, Reader, Uuid, Writer};

/// How a value is written down.
trait Code<'a>: Sized {
    fn put(&self, w: &mut Writer);
    fn get(r: &mut Reader<'a>) -> Result<Self, Malformed>;
}

macro_rules! plain {
    ($($t:ident)*) => { $(impl Code<'_> for $t {
        fn put(&self, w: &mut Writer) { w.$t(*self) }
        fn get(r: &mut Reader<'_>) -> Result<Self, Malformed> { r.$t() }
    })* };
}
plain!(bool i8 i16 i32 u32 i64 u64);

impl Code<'_> for Uuid {
    fn put(&self, w: &mut Writer) {
        w.uuid(*self)
    }

    fn get(r: &mut Reader<'_>) -> Result<Self, Malformed> {
        r.uuid()
    }
}

impl<'a> Code<'a> for &'a str {
    fn put(&self, w: &mut Writer) {
        w.str(self, true)
    }

    fn get(r: &mut Reader<'a>) -> Result<Self, Malformed> {
        r.str(true)
    }
}

impl<'a> Code<'a> for Option<&'a str> {
    fn put(&self, w: &mut Writer) {
        w.maybe_str(*self, true)
    }

    fn get(r: &mut Reader<'a>) -> Result<Self, Malformed> {
        r.maybe_str(true)
    }
}

impl<'a> Code<'a> for &'a [u8] {
    fn put(&self, w: &mut Writer) {
        w.bytes(self, true)
    }

    fn get(r: &mut Reader<'a>) -> Result<Self, Malformed> {
        r.bytes(true)
    }
}

impl<'a, T: Code<'a>> Code<'a> for Vec<T> {
    fn put(&self, w: &mut Writer) {
        w.list(Some(self), true, |w, x| x.put(w))
    }

    fn get(r: &mut Reader<'a>) -> Result<Self, Malformed> {
        r.list(true, T::get)
    }
}

macro_rules! tuples {
    ($(($($t:ident $i:tt),*))*) => { $(impl<'a, $($t: Code<'a>),*> Code<'a> for ($($t,)*) {
        fn put(&self, w: &mut Writer) { $(self.$i.put(w);)* }
        fn get(r: &mut Reader<'a>) -> Result<Self, Malformed> { Ok(($($t::get(r)?,)*)) }
    })* };
}
tuples!((A 0, B 1) (A 0, B 1, C 2) (A 0, B 1, C 2, D 3));

macro_rules! records {
    ($($(#[$doc:meta])* $name:ident { $($field:ident: $t:ty),* $(,)? })*) => { $(
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq)]
        pub struct $name<'a> { $(pub $field: $t),* }

        impl<'a> Code<'a> for $name<'a> {
            fn put(&self, w: &mut Writer) { $(self.$field.put(w);)* }
            fn get(r: &mut Reader<'a>) -> Result<Self, Malformed> { Ok($name { $($field: Code::get(r)?),* }) }
        }
    )* };
}

macro_rules! changes {
    ($($(#[$doc:meta])* $tag:literal $name:ident { $($field:ident: $t:ty),* $(,)? })*) => {
        #[derive(Debug, Clone, PartialEq)]
        pub enum Change<'a> { $($(#[$doc])* $name { $($field: $t),* }),* }

        impl<'a> Change<'a> {
            pub fn write(&self, w: &mut Writer) {
                match self { $(Change::$name { $($field),* } => { w.i8($tag); $($field.put(w);)* })* }
            }

            pub fn read(r: &mut Reader<'a>) -> Result<Self, Malformed> {
                match r.i8()? {
                    $($tag => Ok(Change::$name { $($field: Code::get(r)?),* }),)*
                    _ => Err(Malformed),
                }
            }
        }
    };
}

// The numbers are on disk: never change or reuse one. A change that needs another field gets a new number.
changes! {
    /// `first` is the slot of partition 0, the others follow it.
    1 NewTopic { id: Uuid, name: &'a str, first: u64, count: u32, configs: Vec<(&'a str, &'a str)> }
    2 MorePartitions { id: Uuid, first: u64, count: u32 }
    3 NoTopic { id: Uuid }
    4 Configs { id: Uuid, configs: Vec<(&'a str, &'a str)> }
    /// Records before this offset are gone.
    5 Start { slot: u64, offset: i64 }
    /// For each topic: partition, offset, leader epoch, and the text that came with it.
    6 Offsets { group: &'a str, time: i64, list: Vec<(Uuid, Vec<(i32, i64, i32, &'a str)>)> }
    7 NoOffsets { group: &'a str, list: Vec<(Uuid, Vec<i32>)> }
    8 Group { id: &'a str, generation: i32, kind: &'a str, protocol: Option<&'a str>, leader: &'a str, time: i64, members: Vec<Member<'a>> }
    9 NoGroup { id: &'a str }
    /// A member of a group in which the server shares out the partitions, as it is now, and the epoch of that group.
    10 Consumer { group: &'a str, epoch: i32, member: Consumer<'a> }
    /// The epoch of such a group, and who left it at this time.
    11 NoConsumer { group: &'a str, epoch: i32, time: i64, id: Option<&'a str> }
    /// Rules that say who may do what. Each is there once, however often it comes.
    12 Rules { list: Vec<Rule<'a>> }
    13 NoRules { list: Vec<Rule<'a>> }
    /// How much clients may send and read, as in `quota`.
    14 Limits { list: Vec<Limit<'a>> }
    /// Who has a name for transactions from now on, and with which epoch. What was open under it is aborted, unless it is kept. Only a snapshot
    /// knows when its last transaction began.
    15 Owner {
        name: &'a str,
        producer: i64,
        epoch: i16,
        before: (i64, i16),
        timeout: i32,
        two_phase: bool,
        keep: bool,
        time: i64,
        began: i64,
    }
    /// Positions of a group that belong to a transaction, as in `Offsets`. They count when it is committed.
    16 Positions { producer: i64, epoch: i16, group: &'a str, time: i64, list: Vec<(Uuid, Vec<(i32, i64, i32, &'a str)>)> }
    /// The end of what a producer has open: all of it counts, or nothing. After that the producer has this number and epoch.
    17 End { producer: i64, next: (i64, i16), commit: bool, time: i64 }
    /// Only in a snapshot. What a producer has open: the epoch it began with, and for each partition the offsets as in `stable::Runs`. The groups
    /// are those for which it has positions.
    18 Opened { producer: i64, id: (i64, i16), kept: bool, slots: Vec<(u64, i64, &'a [u8], (i64, i64))>, groups: Vec<&'a str> }
    /// Only in a snapshot. From where to where nothing counts in a partition, because it was aborted.
    19 Aborted { slot: u64, runs: Vec<(i64, i64)> }
    /// Names for transactions that nobody uses any more.
    20 NoOwners { producers: Vec<i64> }
    /// A power cut may have taken something of the names before this one that was confirmed. So nothing that they have open may be committed. Only
    /// the state after a segment has this.
    23 Doubt {}
    30 GroupSettings { kind: i8, name: &'a str, configs: Vec<(&'a str, &'a str)> }
    /// Only in a snapshot: slots below this were given out at some time, and are never given out again.
    22 Slots { next: u64 }
    /// Only in a snapshot. The batches are first sequence, number of records and first offset.
    21 Producer { slot: u64, id: i64, epoch: i16, time: i64, batches: Vec<(i32, i32, i64)> }
}

records! {
    /// What changes for one entity. A part that it does not name is an empty list, and in the other ones `None` is the default. The rates have
    /// the number of what they are about, and are the bits of a floating point number. 0 takes a limit away.
    Limit { user: Vec<Option<&'a str>>, client: Vec<Option<&'a str>>, rates: Vec<(i8, u64)> }
    /// Kind, action and the other fields as in `access`.
    Rule { kind: i8, name: &'a str, prefix: bool, user: &'a str, host: &'a str, action: i8, allow: bool }
    /// Its epoch is -2 while its place waits for it. The partitions are those that it may read, and those that it has to give back.
    Consumer {
        id: &'a str,
        instance: Option<&'a str>,
        client: &'a str,
        host: &'a str,
        rebalance: i32,
        epoch: i32,
        topics: Vec<&'a str>,
        pattern: Option<&'a str>,
        owned: Vec<(Uuid, Vec<i32>)>,
        returns: Vec<(Uuid, Vec<i32>)>,
    }
    Member {
        id: &'a str,
        instance: Option<&'a str>,
        client: &'a str,
        host: &'a str,
        session: i32,
        rebalance: i32,
        protocols: Vec<(&'a str, &'a [u8])>,
        assignment: &'a [u8],
    }
}

#[cfg(test)]
impl Change<'_> {
    fn bytes(&self) -> Vec<u8> {
        let mut w = Writer::default();
        self.write(&mut w);
        w.buf
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changes_come_back_as_they_were() {
        let member = Member {
            id: "m-1",
            instance: None,
            client: "c",
            host: "/10.0.0.1",
            session: 45000,
            rebalance: 300_000,
            protocols: vec![("range", b"abc"), ("sticky", b"")],
            assignment: b"xyz",
        };
        let consumer = Consumer {
            id: "m-1",
            instance: Some("one"),
            client: "c",
            host: "/10.0.0.1",
            rebalance: 300_000,
            epoch: -2,
            topics: vec!["orders", "visits"],
            pattern: Some("bills.*"),
            owned: vec![(Uuid([1; 16]), vec![0, 2])],
            returns: vec![(Uuid([2; 16]), vec![1])],
        };
        let all = [
            Change::NewTopic {
                id: Uuid([7; 16]),
                name: "orders",
                first: 9,
                count: 3,
                configs: vec![("retention.ms", "5")],
            },
            Change::Offsets {
                group: "g",
                time: 5,
                list: vec![(Uuid([1; 16]), vec![(2, 1 << 40, -1, "é"), (3, 0, 0, "")])],
            },
            Change::Positions {
                producer: 1 << 52,
                epoch: 7,
                group: "g",
                time: 5,
                list: vec![(Uuid([1; 16]), vec![(2, 1 << 40, -1, "é"), (3, 0, 0, "")])],
            },
            Change::NoOffsets { group: "g", list: vec![(Uuid([1; 16]), vec![2, 3]), (Uuid([2; 16]), vec![])] },
            Change::Group {
                id: "g",
                generation: 4,
                kind: "consumer",
                protocol: Some("range"),
                leader: "m-1",
                time: 1,
                members: vec![member],
            },
            Change::Producer { slot: 1, id: 5, epoch: 2, time: 3, batches: vec![(0, 10, 500), (10, 1, 510)] },
            Change::Opened {
                producer: 5,
                id: (4, 9),
                kept: true,
                slots: vec![(3, 100, &[1, 2, 0x80, 1], (900, 901)), (1 << 40, 0, &[], (0, 5))],
                groups: vec!["g", ""],
            },
            Change::Aborted { slot: 3, runs: vec![(5, 9), (1 << 50, i64::MAX)] },
            Change::NoOwners { producers: vec![1 << 52, 3] },
            Change::Doubt {},
            Change::Consumer { group: "g", epoch: 7, member: consumer },
            Change::NoConsumer { group: "g", epoch: 8, time: 1, id: Some("m-1") },
            Change::Rules {
                list: vec![Rule {
                    kind: 2,
                    name: "a",
                    prefix: true,
                    user: "User:anna",
                    host: "*",
                    action: 3,
                    allow: false,
                }],
            },
        ];
        for c in all {
            let b = c.bytes();
            assert_eq!(Change::read(&mut Reader::new(&b)), Ok(c));
            (0..b.len()).for_each(|n| assert!(Change::read(&mut Reader::new(&b[..n])).is_err()));
        }
    }
}
