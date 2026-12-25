//! Record batches, format 2. The server stores them as they come: it checks the header and the checksum and fills in the offset.
use super::{error::Error, wire::Reader};

/// Bytes before the first record.
pub const HEAD: usize = 61;
/// The checksum covers everything from here on. What comes before it is the server's to change.
pub const COVERED: usize = 21;

/// What the server needs to know about a batch.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Batch {
    pub base: i64,
    /// Bytes of the whole batch.
    pub len: u32,
    pub crc: u32,
    pub attributes: i16,
    pub count: i32,
    pub first_time: i64,
    pub max_time: i64,
    pub producer: i64,
    pub epoch: i16,
    pub sequence: i32,
}

fn at<const N: usize>(b: &[u8], i: usize) -> [u8; N] {
    b[i..i + N].try_into().unwrap()
}

impl Batch {
    /// Reads the header at the start of `b`. Nothing when `b` does not hold a whole batch.
    pub fn read(b: &[u8]) -> Option<Batch> {
        if b.len() < HEAD || b[16] != 2 {
            return None;
        }
        let len = (i32::from_be_bytes(at(b, 8)) as i64)
            .checked_add(12)
            .filter(|n| (HEAD as i64..=b.len() as i64).contains(n))?;
        let (last, count) = (i32::from_be_bytes(at(b, 23)), i32::from_be_bytes(at(b, 57)));
        Some(Batch {
            base: i64::from_be_bytes(at(b, 0)),
            len: len as u32,
            crc: u32::from_be_bytes(at(b, 17)),
            attributes: i16::from_be_bytes(at(b, 21)),
            // Compaction can remove records from a batch. The offsets it covers stay the same, and those are what counts here.
            count: if (count as i64) <= last as i64 + 1 { last.checked_add(1)? } else { return None },
            first_time: i64::from_be_bytes(at(b, 27)),
            max_time: i64::from_be_bytes(at(b, 35)),
            producer: i64::from_be_bytes(at(b, 43)),
            epoch: i16::from_be_bytes(at(b, 51)),
            sequence: i32::from_be_bytes(at(b, 53)),
        })
    }

    /// The offset after the last record.
    pub fn end(&self) -> i64 {
        self.base + self.count as i64
    }

    pub fn last_sequence(&self) -> i32 {
        ((self.sequence as i64 + self.count as i64 - 1) & i32::MAX as i64) as i32
    }

    pub fn compressed(&self) -> bool {
        self.attributes & 7 != 0
    }

    /// Everything a producer has to get right. One request holds one batch for each partition.
    pub fn check(b: &[u8]) -> Result<Batch, Error> {
        let batch = Batch::read(b).ok_or(Error::InvalidRecord)?;
        let count = i32::from_be_bytes(at(b, 57));
        let control = batch.attributes & 0x20 != 0;
        let identity = batch.producer < 0 || (batch.epoch >= 0 && batch.sequence >= 0);
        if batch.len as usize != b.len() || count != batch.count || count < 1 || control || !identity {
            return Err(Error::InvalidRecord);
        }
        if crc32c::crc32c(&b[COVERED..]) != batch.crc { Err(Error::CorruptMessage) } else { Ok(batch) }
    }
}

/// Gives a batch the time it arrived, which changes its checksum.
pub fn stamp(b: &mut [u8], time: i64) {
    b[22] |= 8;
    b[35..43].copy_from_slice(&time.to_be_bytes());
    let crc = crc32c::crc32c(&b[COVERED..]);
    b[17..21].copy_from_slice(&crc.to_be_bytes());
}

/// Splits bytes that hold whole batches one after the other. A piece at the end is left out.
pub fn split(mut b: &[u8]) -> impl Iterator<Item = (Batch, &[u8])> {
    std::iter::from_fn(move || {
        let batch = Batch::read(b)?;
        let (one, rest) = b.split_at(batch.len as usize);
        b = rest;
        Some((batch, one))
    })
}

fn varint(r: &mut Reader<'_>) -> Option<i64> {
    let mut n = 0u64;
    for shift in (0..64).step_by(7) {
        let b = r.i8().ok()? as u8;
        n |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            return Some((n >> 1) as i64 ^ -((n & 1) as i64));
        }
    }
    None
}

/// One record of an uncompressed batch.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Record<'a> {
    pub offset: i64,
    pub time: i64,
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
}

/// The records of an uncompressed batch.
pub fn records(b: &[u8]) -> impl Iterator<Item = Record<'_>> {
    let batch = Batch::read(b).filter(|b| !b.compressed());
    let mut all = Reader::new(batch.map_or(&[], |x| &b[HEAD..x.len as usize]));
    std::iter::from_fn(move || {
        let (batch, len) = (batch?, varint(&mut all).filter(|_| all.left() > 0)?);
        let mut r = Reader::new(all.take(usize::try_from(len).ok()?).ok()?);
        r.i8().ok()?;
        let (time, offset) = (batch.first_time + varint(&mut r)?, batch.base + varint(&mut r)?);
        let mut text = || -> Option<Option<&[u8]>> {
            usize::try_from(varint(&mut r)?).map_or(Some(None), |n| r.take(n).ok().map(Some))
        };
        Some(Record { offset, time, key: text()?, value: text()? })
    })
}

/// The first record in an uncompressed batch that is at least as new as `time`: its offset and time.
pub fn find_time(b: &[u8], time: i64) -> Option<(i64, i64)> {
    records(b).find(|r| r.time >= time).map(|r| (r.offset, r.time))
}

/// Writes an uncompressed batch. The server itself needs it only in tests and in the load tool.
pub fn build(records: &[(i64, &[u8], &[u8])], producer: i64, epoch: i16, sequence: i32) -> Vec<u8> {
    fn put(o: &mut Vec<u8>, n: i64) {
        let mut n = ((n << 1) ^ (n >> 63)) as u64;
        while n >= 0x80 {
            o.push(n as u8 | 0x80);
            n >>= 7;
        }
        o.push(n as u8);
    }
    let first = records.first().map_or(0, |r| r.0);
    let max = records.iter().map(|r| r.0).max().unwrap_or(0);
    let mut o = vec![0; HEAD];
    let mut one = Vec::new();
    for (i, (time, key, value)) in records.iter().enumerate() {
        one.clear();
        one.push(0);
        put(&mut one, time - first);
        put(&mut one, i as i64);
        put(&mut one, key.len() as i64);
        one.extend_from_slice(key);
        put(&mut one, value.len() as i64);
        one.extend_from_slice(value);
        put(&mut one, 0);
        put(&mut o, one.len() as i64);
        o.extend_from_slice(&one);
    }
    let (len, count) = (o.len() as i32 - 12, records.len() as i32);
    let mut set = |i: usize, b: &[u8]| o[i..i + b.len()].copy_from_slice(b);
    set(8, &len.to_be_bytes());
    set(12, &(-1i32).to_be_bytes());
    set(16, &[2]);
    set(23, &(count - 1).to_be_bytes());
    set(27, &first.to_be_bytes());
    set(35, &max.to_be_bytes());
    set(43, &producer.to_be_bytes());
    set(51, &epoch.to_be_bytes());
    set(53, &sequence.to_be_bytes());
    set(57, &count.to_be_bytes());
    let crc = crc32c::crc32c(&o[COVERED..]);
    o[17..21].copy_from_slice(&crc.to_be_bytes());
    o
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_batch_is_checked_and_searched() {
        let mut b = build(&[(100, b"k", b"one"), (90, b"", b"two"), (250, b"k", b"three")], 7, 0, 5);
        let batch = Batch::check(&b).unwrap();
        assert_eq!(
            (batch.count, batch.first_time, batch.max_time, batch.producer, batch.last_sequence()),
            (3, 100, 250, 7, 7)
        );
        assert_eq!(find_time(&b, 95), Some((0, 100)));
        assert_eq!(find_time(&b, 101), Some((2, 250)));
        assert_eq!(find_time(&b, 251), None);
        let two = [&b[..], &b[..], &b[..30]].concat();
        assert_eq!(split(&two).count(), 2);
        *b.last_mut().unwrap() ^= 1;
        assert_eq!(Batch::check(&b), Err(Error::CorruptMessage));
        assert_eq!(Batch::check(&b[..b.len() - 1]), Err(Error::InvalidRecord));
        assert_eq!(Batch::check(&[]), Err(Error::InvalidRecord));
    }

    #[test]
    fn sequence_numbers_wrap_at_the_largest_int() {
        let b = Batch::check(&build(&[(0, b"", b"a"), (0, b"", b"b"), (0, b"", b"c")], 1, 0, i32::MAX - 1)).unwrap();
        assert_eq!(b.last_sequence(), 0);
    }
}
