//! Record batches, format 2. The server stores them as they come: it checks the header and the checksum and fills in the offset.
use super::{codec, error::Error, wire::Reader};
use crate::buf::Bytes;
use aws_lc_rs::digest;
use std::{
    io::{self, BufRead, ErrorKind::InvalidData, Read, Write},
    ops::Range,
};

/// Bytes before the first record.
pub const HEAD: usize = 61;
/// The checksum covers everything from here on. What comes before it is the server's to change.
pub const COVERED: usize = 21;
/// What a compressed batch opens to at most. Whoever sends more wants to do harm: no consumer could keep that.
const MOST: u64 = i32::MAX as u64;
/// The attribute of a batch whose first time says until when its marks of deleted keys stay.
const MARKS: i16 = 1 << 6;

/// What the server needs to know about a batch.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Batch {
    pub base: i64,
    /// Bytes of the whole batch.
    pub len: u32,
    pub crc: u32,
    pub attributes: i16,
    pub count: i32,
    /// Fewer than offsets if compaction took some out, or none at all.
    pub records: i32,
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
        Batch::head(b).filter(|x| x.len as usize <= b.len())
    }

    /// The same for somebody who only has the header of a batch that is known to be whole.
    pub fn head(b: &[u8]) -> Option<Batch> {
        if b.len() < HEAD || b[16] != 2 {
            return None;
        }
        let len = (i32::from_be_bytes(at(b, 8)) as i64).checked_add(12).filter(|n| *n >= HEAD as i64)?;
        let (base, last) = (i64::from_be_bytes(at(b, 0)), i32::from_be_bytes(at(b, 23)));
        let count = i32::from_be_bytes(at(b, 57));
        // There has to be an offset after the last one.
        base.checked_add(last as i64 + 1)?;
        Some(Batch {
            base,
            len: len as u32,
            crc: u32::from_be_bytes(at(b, 17)),
            attributes: i16::from_be_bytes(at(b, 21)),
            // Compaction can remove records from a batch. The offsets it covers stay the same, and those are what counts here.
            count: if (count as i64) <= last as i64 + 1 { last.checked_add(1)? } else { return None },
            records: count,
            first_time: i64::from_be_bytes(at(b, 27)),
            // Without records there is no time either: it goes with the batch before it, whatever its source has written here.
            max_time: if count > 0 { i64::from_be_bytes(at(b, 35)) } else { -1 },
            producer: i64::from_be_bytes(at(b, 43)),
            epoch: i16::from_be_bytes(at(b, 51)),
            sequence: i32::from_be_bytes(at(b, 53)),
        })
    }

    /// The offset after the last record.
    pub fn end(&self) -> i64 {
        self.base + self.count as i64
    }

    /// When its age begins to count: at the latest time of its records, or when it was stored here if they have none.
    /// Without records it says itself in a copy: it goes with the first record after it.
    pub fn since(&self, stored: i64) -> i64 {
        let time = if self.is_empty() { self.first_time.min(stored) } else { self.max_time };
        if time < 0 { stored } else { time }
    }

    pub fn last_sequence(&self) -> i32 {
        ((self.sequence as i64 + self.count as i64 - 1) & i32::MAX as i64) as i32
    }

    pub fn compressed(&self) -> bool {
        self.attributes & 7 != 0
    }

    /// All records have the time when the batch arrived.
    pub fn stamped(&self) -> bool {
        self.attributes & 8 != 0
    }

    /// It belongs to a transaction, so it counts when that is committed.
    pub fn in_transaction(&self) -> bool {
        self.attributes & 0x10 != 0
    }

    /// It says how a transaction ended, or stands for offsets that hold nothing: see `skip`.
    pub fn is_control(&self) -> bool {
        self.attributes & 0x20 != 0
    }

    /// It has no records for anybody.
    pub fn is_empty(&self) -> bool {
        self.records == 0 || self.is_control()
    }

    /// Everything a producer has to get right. One request holds one batch for each partition.
    pub fn check(b: &[u8]) -> Result<Batch, Error> {
        let batch = Batch::sound(b)?;
        // Only the server says when the marks of deleted keys can go.
        let right = batch.records == batch.count && batch.attributes & MARKS == 0;
        codec::Codec::of(batch.attributes).and(if right { Ok(batch) } else { Err(Error::InvalidRecord) })
    }

    /// The same for a batch that was stored before, here or elsewhere: compaction may have taken records out of it, even all of them.
    pub fn sound(b: &[u8]) -> Result<Batch, Error> {
        let batch = Batch::whole(b)?;
        if batch.is_control() { Err(Error::InvalidRecord) } else { Ok(batch) }
    }

    /// The same for what the server has in its own files. Only there and in answers are batches that `skip` made.
    pub fn whole(b: &[u8]) -> Result<Batch, Error> {
        let batch = Batch::read(b).ok_or(Error::InvalidRecord)?;
        let identity = batch.producer < 0 || (batch.epoch >= 0 && batch.sequence >= 0);
        if batch.len as usize != b.len() || batch.count < 1 || batch.records < 0 || !identity {
            return Err(Error::InvalidRecord);
        }
        if crc32c::crc32c(&b[COVERED..]) != batch.crc { Err(Error::CorruptMessage) } else { Ok(batch) }
    }
}

/// Gives a batch the time it arrived, right where it lies. What the checksum covers begins with the few bytes that change, so for a long batch
/// the new one follows from the old one, without reading everything again.
///
/// # Safety
/// Nobody else may look at these bytes at the same time.
pub unsafe fn stamp(bytes: &Bytes, batch: &Batch, time: i64) -> Batch {
    const HEAD: std::ops::Range<usize> = COVERED..43;
    const LONG: usize = 128 << 10;
    let mut head: [u8; 22] = bytes[HEAD].try_into().unwrap();
    let old = crc32c::crc32c(&head);
    let attributes = batch.attributes | 8;
    head[..2].copy_from_slice(&attributes.to_be_bytes());
    head[14..].copy_from_slice(&time.to_be_bytes());
    let new = crc32c::crc32c(&head);
    let rest = &bytes[HEAD.end..batch.len as usize];
    let crc = if rest.len() < LONG {
        crc32c::crc32c_append(new, rest)
    } else {
        batch.crc ^ crc32c::crc32c_combine(old ^ new, 0, rest.len())
    };
    // SAFETY: the caller makes sure of it.
    unsafe {
        bytes.patch(17, &crc.to_be_bytes());
        bytes.patch(HEAD.start, &head);
    }
    Batch { crc, attributes, max_time: time, ..*batch }
}

/// The bytes of a whole batch, from its first ones.
pub fn length(start: &[u8; 12]) -> usize {
    12 + i32::from_be_bytes(at(start, 8)).max(0) as usize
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

pub fn varint(r: &mut Reader<'_>) -> Option<i64> {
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

/// The records of an uncompressed batch. They end before the first one that does not fit what the batch says: its checksum is no proof of that.
pub fn records(b: &[u8]) -> impl Iterator<Item = Record<'_>> {
    let batch = Batch::read(b).filter(|b| !b.compressed());
    let mut all = Reader::new(batch.map_or(&[], |x| &b[HEAD..x.len as usize]));
    let read = std::iter::from_fn(move || {
        let (batch, len) = (batch?, varint(&mut all).filter(|_| all.left() > 0)?);
        let mut r = Reader::new(all.take(usize::try_from(len).ok()?).ok()?);
        r.i8().ok()?;
        let time = batch.first_time.checked_add(varint(&mut r)?)?;
        let offset = batch.base + varint(&mut r).filter(|n| (0..batch.count as i64).contains(n))?;
        let time = if batch.stamped() { batch.max_time } else { time };
        let mut text = || -> Option<Option<&[u8]>> {
            usize::try_from(varint(&mut r)?).map_or(Some(None), |n| r.take(n).ok().map(Some))
        };
        Some(Record { offset, time, key: text()?, value: text()? })
    });
    read.take(batch.map_or(0, |x| x.records.max(0) as usize))
}

/// What compaction has to know about a record.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Keyed {
    pub offset: i64,
    pub time: i64,
    /// Stands for the key: two keys never have the same number. Nothing for a record without a key.
    pub key: Option<u128>,
    /// Without a value it says that the key was deleted.
    pub value: bool,
}

/// Goes through all records of a batch, also if they are compressed, and tells `each` about them until it says no. A batch whose records do not fit what its
/// header says is an error, and those before the mistake were told by then. It needs the same small memory for every batch: a key goes into
/// its number piece by piece, and a value is passed over. Without `count` every key has the number 0, which is much less work.
pub fn keys(b: &[u8], count: bool, each: impl FnMut(Keyed) -> bool) -> io::Result<()> {
    read_keys(b, count, &mut 0, each)
}

/// The same, and adds the bytes of the records to `opened`, also if there is a mistake later.
pub fn read_keys(b: &[u8], count: bool, opened: &mut u64, mut each: impl FnMut(Keyed) -> bool) -> io::Result<()> {
    read_versions(b, count, opened, None, |k, _, _| each(k))
}

/// Only the header strategy opens the headers. Number records by position, even where offsets have gaps.
pub(crate) fn read_versions(
    b: &[u8],
    count: bool,
    opened: &mut u64,
    header: Option<&[u8]>,
    mut each: impl FnMut(Keyed, Option<i64>, usize) -> bool,
) -> io::Result<()> {
    let most = *opened + MOST;
    let batch = Batch::read(b).ok_or(InvalidData)?;
    let codec = codec::Codec::of(batch.attributes).map_err(|_| InvalidData)?;
    let mut all = codec::open(codec, &b[HEAD..batch.len as usize])?;
    let mut next = 0;
    for index in 0..batch.records {
        let len = u64::try_from(number(&mut all)?).map_err(|_| InvalidData)?;
        *opened += len.min(MOST);
        if *opened > most {
            return Err(InvalidData.into());
        }
        let mut one = all.by_ref().take(len);
        one.read_exact(&mut [0])?;
        let time = batch.first_time.checked_add(number(&mut one)?).ok_or(InvalidData)?;
        let place = number(&mut one)?;
        // Offsets only go up, and stay within what the batch covers.
        if !(next..batch.count as i64).contains(&place) {
            return Err(InvalidData.into());
        }
        next = place + 1;
        let key = match number(&mut one)? {
            -1 => None,
            len if !count => pass(&mut one, len, |_| ()).map(|_| Some(0))?,
            len => {
                let mut sum = digest::Context::new(&digest::SHA256);
                pass(&mut one, len, |part| sum.update(part))?;
                Some(u128::from_be_bytes(at(sum.finish().as_ref(), 0)))
            }
        };
        let value = number(&mut one)?;
        pass(&mut one, value.max(0), |_| ())?;
        let version = header.and_then(|field| last_header(&mut one, field).ok().flatten());
        let left = one.limit();
        pass(&mut one, left as i64, |_| ())?;
        let time = if batch.stamped() { batch.max_time } else { time };
        if !each(Keyed { offset: batch.base + place, time, key, value: value >= 0 }, version, index as usize) {
            return Ok(());
        }
    }
    if all.fill_buf()?.is_empty() { Ok(()) } else { Err(InvalidData.into()) }
}

/// A null or ill-sized last occurrence also overrides earlier ones. Never allocate from a length on the wire.
fn last_header(from: &mut impl BufRead, field: &[u8]) -> io::Result<Option<i64>> {
    let mut found = None;
    for _ in 0..number(from)? {
        let mut name = Some(field);
        let len = number(from)?;
        pass(from, len, |part| name = name.and_then(|rest| rest.strip_prefix(part)))?;
        let len = number(from)?;
        if name == Some(&[][..]) {
            if len == 8 {
                let mut value = [0; 8];
                from.read_exact(&mut value)?;
                found = Some(i64::from_be_bytes(value));
                continue;
            }
            found = None;
        }
        pass(from, len.max(0), |_| ())?;
    }
    Ok(found)
}

/// An answer to a producer names so many wrong records. A few bytes can hold very many of them.
pub const NAMED: usize = 1 << 16;

/// Which records of a batch have no key, by their place in it: a compacted topic does not take them. Names `most` of them, and says only that there are
/// some when that is nothing.
pub fn bare(b: &[u8], most: usize) -> Result<Vec<i32>, Error> {
    let (mut all, mut place, mut more) = (Vec::new(), 0, false);
    let read = keys(b, false, |k| {
        if k.key.is_none() {
            more = all.len() >= most;
            if !more {
                all.push(place);
            }
        }
        place += 1;
        !more
    });
    if read.is_err() || more && all.is_empty() { Err(Error::InvalidRecord) } else { Ok(all) }
}

/// What compaction leaves of a batch.
#[derive(Debug, PartialEq)]
pub enum Rest {
    /// It stays as it is.
    All,
    /// It covers the same offsets with fewer records, or says now until when its deleted keys stay.
    Some(Vec<u8>),
    Nothing,
}

/// Until when the marks of deleted keys in this batch stay, if a compaction has said so.
pub fn marks(b: &Batch) -> Option<i64> {
    (b.attributes & MARKS != 0).then_some(b.first_time)
}

/// Takes the records out of a batch that `keep` does not want, also if it is compressed. A record without a value says that its key was deleted. Such
/// a mark has to stay for a while, so that consumers hear of it, and its time begins when it is compacted for the first time. From then on the
/// batch says until when, in the field of its first time, as KIP-534 wants it: `until`.
///
/// A batch is an error if its records do not fit what its header says. Nobody can know what is in it, so it has to stay.
pub fn compact(b: &[u8], until: i64, opened: &mut u64, mut keep: impl FnMut(Keyed) -> bool) -> io::Result<Rest> {
    compact_by(b, until, opened, None, |k, _, _| keep(k))
}

pub(crate) fn compact_by(
    b: &[u8],
    until: i64,
    opened: &mut u64,
    header: Option<&[u8]>,
    mut keep: impl FnMut(Keyed, Option<i64>, usize) -> bool,
) -> io::Result<Rest> {
    let batch = Batch::read(b).ok_or(InvalidData)?;
    // One bit for each record.
    let (mut stays, mut n, mut some, mut marked, mut times) = (Vec::new(), 0, 0, false, None);
    read_versions(b, true, opened, header, |k, version, pos| {
        let yes = keep(k, version, pos);
        if n % 64 == 0 {
            stays.push(0u64);
        }
        if yes {
            stays[n / 64] |= 1 << (n % 64);
            (some, marked) = (some + 1, marked | !k.value);
            times = times.map_or(Some((k.time, k.time)), |(first, latest)| Some((first, k.time.max(latest))));
        }
        n += 1;
        true
    })?;
    let old = marks(&batch);
    let Some((earliest, latest)) = times else { return Ok(Rest::Nothing) };
    if some == batch.records && marked == old.is_some() {
        return Ok(Rest::All);
    }
    // The times of the records are distances from the first one.
    let (first, attributes) = match old {
        // The last mark is gone, and this is a time again.
        Some(_) if !marked => (earliest, batch.attributes & !MARKS),
        _ if !marked => (batch.first_time, batch.attributes),
        Some(until) => (until, batch.attributes),
        None => (until, batch.attributes | MARKS),
    };
    let codec = codec::Codec::of(batch.attributes).map_err(|_| InvalidData)?;
    let mut all = codec::open(codec, &b[HEAD..batch.len as usize])?;
    let mut o = codec::Packer::new(codec, b[..HEAD].to_vec())?;
    let (mut start, mut whole) = (Vec::new(), Vec::new());
    for n in 0..n {
        let len = number(&mut all)?;
        let mut one = all.by_ref().take(len as u64);
        if stays[n / 64] & 1 << (n % 64) == 0 {
            let left = one.limit();
            pass(&mut one, left as i64, |_| ())?;
            continue;
        }
        let mut attributes = [0];
        one.read_exact(&mut attributes)?;
        start.clear();
        start.extend_from_slice(&attributes);
        let time = batch.first_time.wrapping_add(number(&mut one)?);
        put(&mut start, time.wrapping_sub(first));
        let left = one.limit() as i64;
        whole.clear();
        put(&mut whole, start.len() as i64 + left);
        whole.extend_from_slice(&start);
        o.write_all(&whole)?;
        let mut result = Ok(());
        pass(&mut one, left, |part| {
            if result.is_ok() {
                result = o.write_all(part);
            }
        })?;
        result?;
    }
    let mut o = o.finish()?;
    let len = i32::try_from(o.len() - 12).map_err(|_| InvalidData)?;
    o[8..12].copy_from_slice(&len.to_be_bytes());
    o[21..23].copy_from_slice(&attributes.to_be_bytes());
    o[27..35].copy_from_slice(&first.to_be_bytes());
    o[35..43].copy_from_slice(&latest.to_be_bytes());
    o[57..61].copy_from_slice(&some.to_be_bytes());
    let crc = crc32c::crc32c(&o[COVERED..]);
    o[17..21].copy_from_slice(&crc.to_be_bytes());
    Ok(Rest::Some(o))
}

/// A batch without records. It says that these offsets have none any more.
pub fn hole(offsets: Range<i64>, time: i64) -> Vec<u8> {
    let mut o = vec![0; HEAD];
    let mut set = |i: usize, b: &[u8]| o[i..i + b.len()].copy_from_slice(b);
    set(0, &offsets.start.to_be_bytes());
    set(8, &(HEAD as i32 - 12).to_be_bytes());
    set(16, &[2]);
    set(23, &((offsets.end - offsets.start - 1) as i32).to_be_bytes());
    set(27, &time.to_be_bytes());
    set(35, &time.to_be_bytes());
    set(43, &[0xff; 14]);
    let crc = crc32c::crc32c(&o[COVERED..]);
    o[17..21].copy_from_slice(&crc.to_be_bytes());
    o
}

/// Stands for offsets that have nothing for anybody: the end of a transaction without a producer. Clients go on behind it, and it is no record for
/// them. Some of them do not get past a batch without records if nothing else comes with it. `time` is the latest one of what was there.
pub fn skip(offsets: Range<i64>, time: i64) -> Vec<u8> {
    let mut o = build_any(&[(time, Some(&[0, 0, 0, 1]), Some(&[0; 6]))], -1, -1, -1);
    o[COVERED..COVERED + 2].copy_from_slice(&0x30i16.to_be_bytes());
    o[23..27].copy_from_slice(&((offsets.end - offsets.start - 1) as i32).to_be_bytes());
    let crc = crc32c::crc32c(&o[COVERED..]);
    o[17..21].copy_from_slice(&crc.to_be_bytes());
    o[..8].copy_from_slice(&offsets.start.to_be_bytes());
    o
}

/// The same for one offset.
pub fn past(offset: i64) -> Vec<u8> {
    skip(offset..offset + 1, -1)
}

/// The same as `varint`, out of a stream.
fn number(from: &mut impl BufRead) -> io::Result<i64> {
    let mut n = 0u64;
    for shift in (0..64).step_by(7) {
        let b = *from.fill_buf()?.first().ok_or(InvalidData)?;
        from.consume(1);
        n |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            return Ok((n >> 1) as i64 ^ -((n & 1) as i64));
        }
    }
    Err(InvalidData.into())
}

/// Shows the next `len` bytes piece by piece.
fn pass(from: &mut impl BufRead, len: i64, mut each: impl FnMut(&[u8])) -> io::Result<()> {
    let mut left = usize::try_from(len).map_err(|_| InvalidData)?;
    while left > 0 {
        let part = from.fill_buf()?;
        let n = part.len().min(left);
        if n == 0 {
            return Err(InvalidData.into());
        }
        each(&part[..n]);
        from.consume(n);
        left -= n;
    }
    Ok(())
}

/// The first record of a batch from `start` on that is at least as new as `time`: its offset and time. A compressed batch is not opened: the
/// consumer skips to the right record itself.
pub fn find_time(b: &[u8], start: i64, time: i64) -> Option<(i64, i64)> {
    let head = Batch::read(b).filter(|h| !h.is_empty() && h.end() > start && h.max_time >= time)?;
    let found = records(b).find(|r| r.offset >= start && r.time >= time).map(|r| (r.offset, r.time));
    // The one that was meant can lie before the start, and then the search goes on in the next batch.
    let deleted = head.base < start && !head.compressed();
    found.or((!deleted).then_some((head.base.max(start), head.max_time)))
}

/// The same in several batches that follow each other. With -3 it is the first of the newest records.
pub fn search(all: &[Bytes], start: i64, time: i64) -> Option<(i64, i64)> {
    let time = if time == -3 { all.iter().filter_map(|b| latest(b, start)).max()? } else { time };
    all.iter().find_map(|b| find_time(b, start, time))
}

/// The latest time of the records of a batch from `start` on.
pub fn latest(b: &[u8], start: i64) -> Option<i64> {
    let head = Batch::read(b).filter(|h| !h.is_empty() && h.end() > start)?;
    if head.base >= start || head.compressed() {
        return Some(head.max_time);
    }
    records(b).filter(|r| r.offset >= start).map(|r| r.time.min(head.max_time)).max()
}

fn put(o: &mut Vec<u8>, n: i64) {
    let mut n = ((n << 1) ^ (n >> 63)) as u64;
    while n >= 0x80 {
        o.push(n as u8 | 0x80);
        n >>= 7;
    }
    o.push(n as u8);
}

/// Writes an uncompressed batch. The server itself needs it only in tests and in the load tool.
pub fn build(records: &[(i64, &[u8], &[u8])], producer: i64, epoch: i16, sequence: i32) -> Vec<u8> {
    let records: Vec<Written> = records.iter().map(|r| (r.0, Some(r.1), Some(r.2))).collect();
    build_any(&records, producer, epoch, sequence)
}

/// The time, the key and the value of a record.
pub type Written<'a> = (i64, Option<&'a [u8]>, Option<&'a [u8]>);

/// The same for records that may have no key or no value.
pub fn build_any(records: &[Written], producer: i64, epoch: i16, sequence: i32) -> Vec<u8> {
    build_with(records, producer, epoch, sequence, |_, one| put(one, 0))
}

#[cfg(test)]
pub(crate) fn versions(
    records: &[Written],
    headers: impl Fn(usize) -> Vec<(&'static [u8], Option<Vec<u8>>)>,
) -> Vec<u8> {
    build_with(records, -1, -1, -1, |i, one| {
        let fields = headers(i);
        put(one, fields.len() as i64);
        for (name, data) in fields {
            put(one, name.len() as i64);
            one.extend_from_slice(name);
            put(one, data.as_ref().map_or(-1, |d| d.len() as i64));
            one.extend_from_slice(data.as_deref().unwrap_or_default());
        }
    })
}

fn build_with(
    records: &[Written],
    producer: i64,
    epoch: i16,
    sequence: i32,
    headers: impl Fn(usize, &mut Vec<u8>),
) -> Vec<u8> {
    let first = records.first().map_or(0, |r| r.0);
    let max = records.iter().map(|r| r.0).max().unwrap_or(0);
    let mut o = vec![0; HEAD];
    let mut one = Vec::new();
    for (i, (time, key, value)) in records.iter().enumerate() {
        one.clear();
        one.push(0);
        put(&mut one, time - first);
        put(&mut one, i as i64);
        for text in [key, value] {
            put(&mut one, text.map_or(-1, |t| t.len() as i64));
            one.extend_from_slice(text.unwrap_or(&[]));
        }
        headers(i, &mut one);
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

/// Compresses an uncompressed batch, as a client does it.
pub fn pack(b: &[u8], codec: codec::Codec) -> io::Result<Vec<u8>> {
    let mut o = [&b[..HEAD], &codec.pack(&b[HEAD..])?].concat();
    let len = o.len() as i32 - 12;
    o[8..12].copy_from_slice(&len.to_be_bytes());
    o[22] = o[22] & !7 | (codec as u8 + 1);
    let crc = crc32c::crc32c(&o[COVERED..]);
    o[17..21].copy_from_slice(&crc.to_be_bytes());
    Ok(o)
}

/// What compaction leaves of an uncompressed batch: the records at the offsets that `keep` names. It covers the same offsets as before, even
/// without any record, and then it also says the same time.
pub fn thin(b: &[u8], keep: impl Fn(i64) -> bool) -> Vec<u8> {
    let (mut o, mut rest, mut count, mut max) = (b[..HEAD].to_vec(), &b[HEAD..], 0i32, None);
    for r in records(b) {
        let mut one = Reader::new(rest);
        let len = varint(&mut one).unwrap_or(0) as usize;
        let (one, after) = rest.split_at(rest.len() - one.left() + len);
        rest = after;
        if keep(r.offset) {
            o.extend_from_slice(one);
            (count, max) = (count + 1, max.max(Some(r.time)));
        }
    }
    let len = o.len() as i32 - 12;
    o[8..12].copy_from_slice(&len.to_be_bytes());
    o[57..61].copy_from_slice(&count.to_be_bytes());
    if let Some(max) = max {
        o[35..43].copy_from_slice(&max.to_be_bytes());
    }
    let crc = crc32c::crc32c(&o[COVERED..]);
    o[17..21].copy_from_slice(&crc.to_be_bytes());
    o
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_found_in_every_kind_of_batch() {
        let long = vec![7; 100_000];
        let plain = build(&[(10, b"a", b"1"), (12, &long, b"2"), (11, b"", b""), (13, b"a", &long)], 7, 0, 0);
        let read = |b: &[u8]| {
            let mut all = Vec::new();
            keys(b, true, |k| {
                all.push(k);
                true
            })
            .map(|_| all)
        };
        let all = read(&plain).unwrap();
        assert_eq!(all.iter().map(|k| (k.offset, k.time)).collect::<Vec<_>>(), [(0, 10), (1, 12), (2, 11), (3, 13)]);
        assert!(
            all[0].key == all[3].key && all[0].key != all[1].key && all[1].key != all[2].key && all[2].key.is_some()
        );
        for codec in codec::Codec::ALL {
            let b = pack(&plain, codec).unwrap();
            assert!(Batch::check(&b).is_ok() && read(&b).unwrap() == all, "{codec:?}");
            assert_eq!(read(&thin(&plain, |o| o != 1)).unwrap(), [all[0], all[2], all[3]]);
            // One byte more or less than the header says.
            let changed = |records: &[u8]| {
                let b = [&plain[..HEAD], records].concat();
                read(&pack(&b, codec).unwrap()).is_err()
            };
            assert!(changed(&[&plain[HEAD..], &[0]].concat()) && changed(&plain[HEAD..plain.len() - 1]), "{codec:?}");
        }
        // One without a key, one without a value, and a stop in between.
        let bare = [&[14, 0, 0, 0, 1, 2, b'x', 0][..], &[14, 0, 0, 2, 2, b'k', 1, 0]].concat();
        let two = build(&[(5, b"", b""), (5, b"", b"")], -1, -1, -1);
        let mut b = [&two[..HEAD], &bare].concat();
        b[8..12].copy_from_slice(&(HEAD as i32 - 12 + 16).to_be_bytes());
        assert_eq!(
            read(&b).unwrap().iter().map(|k| (k.key.is_some(), k.value)).collect::<Vec<_>>(),
            [(false, true), (true, false)]
        );
        let mut seen = 0;
        keys(&b, false, |k| {
            seen += 1;
            k.key.is_some()
        })
        .unwrap();
        assert_eq!(seen, 1);
    }

    #[test]
    fn a_batch_is_checked_and_searched() {
        let mut b = build(&[(100, b"k", b"one"), (90, b"", b"two"), (250, b"k", b"three")], 7, 0, 5);
        let batch = Batch::check(&b).unwrap();
        assert_eq!(
            (batch.count, batch.first_time, batch.max_time, batch.producer, batch.last_sequence()),
            (3, 100, 250, 7, 7)
        );
        assert_eq!([95, 101, 251].map(|time| find_time(&b, 0, time)), [Some((0, 100)), Some((2, 250)), None]);
        // What lies before the start is deleted.
        assert_eq!([(1, 80), (1, 95), (3, 80)].map(|x| find_time(&b, x.0, x.1)), [Some((1, 90)), Some((2, 250)), None]);
        let c = build(&[(300, b"", b"deleted"), (200, b"", b"there")], -1, -1, -1);
        assert_eq!((find_time(&c, 1, 201), find_time(&c, 1, 200)), (None, Some((1, 200))));
        assert_eq!([0, 1, 2].map(|start| latest(&c, start)), [Some(300), Some(200), None]);
        let two = [&b[..], &b[..], &b[..30]].concat();
        assert_eq!(split(&two).count(), 2);
        *b.last_mut().unwrap() ^= 1;
        assert_eq!(Batch::check(&b), Err(Error::CorruptMessage));
        assert_eq!(Batch::check(&b[..b.len() - 1]), Err(Error::InvalidRecord));
        assert_eq!(Batch::check(&[]), Err(Error::InvalidRecord));
        // Kinds of compression that there are not, and what only the server says.
        for (attributes, right) in [(4, true), (5, false), (7, false), (MARKS, false)] {
            let mut b = build(&[(100, b"k", b"one")], -1, -1, -1);
            b[21..23].copy_from_slice(&i16::to_be_bytes(attributes));
            let crc = crc32c::crc32c(&b[COVERED..]);
            b[17..21].copy_from_slice(&crc.to_be_bytes());
            assert_eq!((Batch::check(&b).is_ok(), Batch::sound(&b).is_ok()), (right, true), "{attributes}");
        }
    }

    #[test]
    fn a_stamp_changes_the_time_and_the_checksum_follows() {
        for size in [1, 100, 5000, 128 << 10, 3_000_000] {
            let records = Bytes::from(&build(&[(5, b"", &vec![7; size]), (9, b"k", b"v")], 3, 1, 8)[..]);
            let before = Batch::check(&records).unwrap();
            // SAFETY: nobody else has these bytes.
            let after = unsafe { stamp(&records, &before, 1_700_000_000_000) };
            assert_eq!(Batch::check(&records), Ok(after), "{size}");
            assert_eq!(after, Batch { crc: after.crc, attributes: 8, max_time: 1_700_000_000_000, ..before });
        }
    }

    #[test]
    fn sequence_numbers_wrap_at_the_largest_int() {
        let b = Batch::check(&build(&[(0, b"", b"a"), (0, b"", b"b"), (0, b"", b"c")], 1, 0, i32::MAX - 1)).unwrap();
        assert_eq!(b.last_sequence(), 0);
    }

    #[test]
    fn records_keep_to_what_the_batch_says() {
        fn changed(b: &[u8], changes: &[(usize, &[u8])]) -> Vec<u8> {
            let mut b = b.to_vec();
            for (at, bytes) in changes {
                b[*at..at + bytes.len()].copy_from_slice(bytes);
            }
            let crc = crc32c::crc32c(&b[COVERED..]);
            b[17..21].copy_from_slice(&crc.to_be_bytes());
            b
        }
        let three = build(&[(1, b"a", b"1"), (2, b"b", b"2"), (3, b"c", b"3")], -1, -1, -1);
        // The header says that there is only one. What compaction leaves of it can still be read.
        let more = changed(&three, &[(23, &0i32.to_be_bytes()), (57, &1i32.to_be_bytes())]);
        assert_eq!(Batch::check(&more).map(|b| b.records), Ok(1));
        assert_eq!(Batch::sound(&thin(&more, |_| true)).map(|b| b.records), Ok(1));
        assert_eq!(records(&more).map(|r| r.offset).collect::<Vec<_>>(), [0]);
        // The first record is at -1 or at 3, and that is in another batch.
        for offset in [1, 6] {
            let other = changed(&three, &[(HEAD + 3, &[offset])]);
            assert!(Batch::check(&other).is_ok());
            assert_eq!(records(&other).next(), None);
        }
    }

    #[test]
    fn the_offset_after_a_batch_is_never_too_large() {
        let mut b = build(&[(0, b"", b"a")], -1, -1, -1);
        for (base, end) in [(i64::MAX, None), (i64::MAX - 1, Some(i64::MAX))] {
            b[..8].copy_from_slice(&base.to_be_bytes());
            assert_eq!(Batch::read(&b).map(|b| b.end()), end);
        }
    }
}
