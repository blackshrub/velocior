//! The journal: where every change goes first.
//!
//! It is a chain of *chunks*. A chunk that is full turns into a segment, see `archive`. Changes that arrive together form a group, and a group is
//! one write. It starts at a disk block:
//!
//! ```text
//! head (48 bytes) | one entry of 24 bytes for each change | the payloads, one after the other | zeros up to the next block
//! ```
//!
//! The checksum of a group covers its head and entries. Each entry holds the checksum of its payload, which for a record batch is the one the
//! producer calculated. So the payload is never summed a second time. The head also names the checksum of the group before it. Reading the
//! journal follows that chain and stops where it breaks: at a write that never finished, or at a group from an earlier use of the same file.
//!
//! A chunk can lie in several files, its *lanes*, because a system lets only one thread at a time write to a file. Each write on its way then has
//! a lane for itself. The chain leads from one lane to another, so there is still one order for everything.
use crate::{
    buf::{BLOCK, Buf, Bytes, blocks},
    protocol::batch::COVERED,
};
use std::{io, sync::Arc};

const MAGIC: u32 = 0x4c4e_524a;
const HEAD: usize = 48;
const ENTRY: usize = 24;

/// What an entry holds.
pub const BATCH: u8 = 1;
pub const CHANGE: u8 = 2;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Entry {
    pub kind: u8,
    /// For a batch: which partition, and the offset of its first record.
    pub slot: u32,
    pub base: i64,
    pub len: u32,
    pub crc: u32,
}

/// Where the journal continues: after which group, and the checksum that the next group has to name.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Cursor {
    pub seq: u64,
    pub crc: u32,
}

/// Changes that will go to the disk together.
#[derive(Debug, Default)]
pub struct Group {
    pub chunk: u64,
    pub payload: usize,
    pub changes: Vec<(Entry, Bytes)>,
}

impl Group {
    pub fn new(chunk: u64) -> Group {
        Group { chunk, ..Default::default() }
    }

    /// Bytes on disk, once a payload of `more` bytes is added.
    pub fn size_with(&self, more: usize) -> usize {
        length(self.changes.len() + 1, self.payload + more)
    }

    pub fn size(&self) -> usize {
        length(self.changes.len(), self.payload)
    }

    pub fn add(&mut self, entry: Entry, payload: Bytes) {
        self.payload += entry.len as usize;
        self.changes.push((entry, payload));
    }
}

/// Where a group lies.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Place {
    pub chunk: u64,
    pub lane: u32,
    pub pos: u64,
}

/// One write, ready for a writer.
pub struct Job {
    pub place: Place,
    pub seq: u64,
    /// Always whole blocks.
    pub len: usize,
    time: i64,
    head: Vec<u8>,
    changes: Vec<(Entry, Bytes)>,
}

/// A group on disk, as it stays in memory.
pub struct Kept {
    pub place: Place,
    pub seq: u64,
    pub len: usize,
    /// When the group was made.
    pub time: i64,
    /// Each entry with its payload, and where in the group that begins.
    pub parts: Vec<(Entry, u32, Bytes)>,
}

/// How long a group with this many entries and bytes of payload is on disk.
pub fn length(entries: usize, payload: usize) -> usize {
    blocks(HEAD + ENTRY * entries + payload)
}

/// Finishes a group. Returns the write for it and the cursor after it.
pub fn close(after: Cursor, run: u32, time: i64, place: Place, group: Group) -> (Job, Cursor) {
    let Group { payload, changes: mut group, .. } = group;
    // The batches of a partition lie next to each other, so that they can later be read in one go. Other changes keep their place, because a
    // batch may need what a change before it did.
    group.chunk_by_mut(|a, b| (a.0.kind, b.0.kind) == (BATCH, BATCH)).for_each(|b| b.sort_by_key(|x| x.0.slot));
    let len = length(group.len(), payload);
    let mut h = Vec::with_capacity(HEAD + ENTRY * group.len());
    let seq = after.seq + 1;
    h.extend_from_slice(&MAGIC.to_le_bytes());
    h.extend_from_slice(&[0; 4]);
    h.extend_from_slice(&after.crc.to_le_bytes());
    // Different for every start of the server, so no write of an earlier run can repeat the checksum of this one.
    h.extend_from_slice(&run.to_le_bytes());
    h.extend_from_slice(&seq.to_le_bytes());
    h.extend_from_slice(&time.to_le_bytes());
    h.extend_from_slice(&(len as u64).to_le_bytes());
    h.extend_from_slice(&(group.len() as u64).to_le_bytes());
    for (e, _) in &group {
        h.extend_from_slice(&(e.kind as u32).to_le_bytes());
        h.extend_from_slice(&e.slot.to_le_bytes());
        h.extend_from_slice(&e.len.to_le_bytes());
        h.extend_from_slice(&e.crc.to_le_bytes());
        h.extend_from_slice(&e.base.to_le_bytes());
    }
    let crc = crc32c::crc32c(&h[8..]);
    h[4..8].copy_from_slice(&crc.to_le_bytes());
    (Job { place, seq, len, time, head: h, changes: group }, Cursor { seq, crc })
}

impl Job {
    /// The pieces to write one after the other, and what stays in memory. Payloads of at least `large` bytes are written from where they are,
    /// the others are copied next to each other.
    pub fn gather(&self, large: usize) -> (Vec<Bytes>, Kept) {
        let apart: usize = self.changes.iter().map(|c| c.1.len()).filter(|n| *n >= large).sum();
        let mut buf = Buf::new(self.len - apart);
        buf[..self.head.len()].copy_from_slice(&self.head);
        let mut end = self.head.len();
        // The first offset and the leader epoch are not part of the producer's checksum: they are for the server to fill in.
        for (e, b) in &self.changes {
            if b.len() < large {
                let to = &mut buf[end..end + b.len()];
                to.copy_from_slice(b);
                if e.kind == BATCH {
                    to[..8].copy_from_slice(&e.base.to_be_bytes());
                    to[12..16].fill(0);
                }
                end += b.len();
            } else if e.kind == BATCH {
                // SAFETY: the request that brought the batch is done, and nobody gets to see the batch before it is written.
                unsafe {
                    b.patch(0, &e.base.to_be_bytes());
                    b.patch(12, &[0; 4]);
                }
            }
        }
        buf[end..].fill(0);
        let (buf, mut pieces, mut parts) = (Arc::new(buf), Vec::new(), Vec::with_capacity(self.changes.len()));
        let (mut from, mut to, mut at) = (0, self.head.len(), self.head.len());
        for (e, b) in &self.changes {
            let bytes = if b.len() < large {
                to += b.len();
                Bytes::new(&buf, to - b.len(), b.len())
            } else {
                if to > from {
                    pieces.push(Bytes::new(&buf, from, to - from));
                    from = to;
                }
                pieces.push(b.clone());
                b.clone()
            };
            parts.push((*e, at as u32, bytes));
            at += b.len();
        }
        if buf.len() > from {
            pieces.push(Bytes::new(&buf, from, buf.len() - from));
        }
        (pieces, Kept { place: self.place, seq: self.seq, len: self.len, time: self.time, parts })
    }
}

fn u32_at(b: &[u8], i: usize) -> u32 {
    u32::from_le_bytes(b[i..i + 4].try_into().unwrap())
}

fn u64_at(b: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(b[i..i + 8].try_into().unwrap())
}

fn entry(group: &[u8], i: usize) -> Entry {
    let at = HEAD + ENTRY * i;
    Entry {
        kind: group[at],
        slot: u32_at(group, at + 4),
        len: u32_at(group, at + 8),
        crc: u32_at(group, at + 12),
        base: u64_at(group, at + 16) as i64,
    }
}

/// The entries of a group and where the payload of each one starts.
fn entries(group: &[u8]) -> impl Iterator<Item = (Entry, u32)> {
    let count = u64_at(group, 40) as usize;
    let mut at = HEAD + ENTRY * count;
    (0..count).map(move |i| {
        let (e, start) = (entry(group, i), at as u32);
        at += e.len as usize;
        (e, start)
    })
}

fn sound(group: &[u8], after: Cursor) -> bool {
    let start = HEAD as u64 + ENTRY as u64 * u64_at(group, 40);
    if start > group.len() as u64 || crc32c::crc32c(&group[8..start as usize]) != u32_at(group, 4) {
        return false;
    }
    debug_assert_eq!(u64_at(group, 16), after.seq + 1);
    entries(group).all(|(e, at)| match group.get(at as usize..at as usize + e.len as usize) {
        // The part that the producer's checksum leaves out has to say what the entry says.
        Some(p) if e.kind == BATCH => {
            let stated = [
                &e.base.to_be_bytes()[..],
                &(e.len.wrapping_sub(12)).to_be_bytes(),
                &[0, 0, 0, 0, 2],
                &e.crc.to_be_bytes(),
            ];
            p.len() > COVERED && p[..COVERED] == *stated.concat() && crc32c::crc32c(&p[COVERED..]) == e.crc
        }
        Some(p) => crc32c::crc32c(p) == e.crc,
        None => false,
    })
}

/// Reads the group at a place, in a file of `size` bytes, if it is complete and comes after `after`. `read` fills a buffer from a position.
pub fn next(
    place: Place,
    size: u64,
    after: Cursor,
    mut read: impl FnMut(u64, &mut [u8]) -> io::Result<()>,
) -> io::Result<Option<(Kept, Cursor)>> {
    if place.pos + BLOCK as u64 > size {
        return Ok(None);
    }
    let mut first = Buf::new(BLOCK);
    read(place.pos, &mut first)?;
    let len = u64_at(&first, 32);
    let follows = u32_at(&first, 0) == MAGIC && u32_at(&first, 8) == after.crc && u64_at(&first, 16) == after.seq + 1;
    if !follows || len == 0 || !len.is_multiple_of(BLOCK as u64) || len > size - place.pos {
        return Ok(None);
    }
    let mut group = if len as usize == BLOCK { first } else { Buf::new(len as usize) };
    if len as usize > BLOCK {
        read(place.pos, &mut group)?;
    }
    if !sound(&group, after) {
        return Ok(None);
    }
    let (cursor, time) = (Cursor { seq: after.seq + 1, crc: u32_at(&group, 4) }, u64_at(&group, 24) as i64);
    let group = Arc::new(group);
    let parts = entries(&group).map(|(e, at)| (e, at, Bytes::new(&group, at as usize, e.len as usize))).collect();
    Ok(Some((Kept { place, seq: cursor.seq, len: len as usize, time, parts }, cursor)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::batch;

    fn change(b: Vec<u8>) -> (Entry, Bytes) {
        (Entry { kind: CHANGE, slot: 0, base: 0, len: b.len() as u32, crc: crc32c::crc32c(&b) }, b[..].into())
    }

    fn group(changes: Vec<(Entry, Bytes)>) -> Group {
        let mut g = Group::new(1);
        changes.into_iter().for_each(|c| g.add(c.0, c.1));
        g
    }

    fn at(lane: u32, pos: usize) -> Place {
        Place { chunk: 1, lane, pos: pos as u64 }
    }

    /// Writes a group, and checks that it is the same with and without copying.
    fn put(disk: &mut [u8], job: &Job) {
        let whole = |large| job.gather(large).0.iter().flat_map(|p| p.to_vec()).collect::<Vec<u8>>();
        assert_eq!((whole(usize::MAX).len(), whole(usize::MAX)), (job.len, whole(100)));
        disk[job.place.pos as usize..][..job.len].copy_from_slice(&whole(100));
    }

    fn read_all(disk: &[u8], mut after: Cursor) -> (Vec<Vec<u8>>, Cursor) {
        let (mut seen, mut pos) = (Vec::new(), 0);
        while let Some((group, next)) = super::next(at(0, pos), disk.len() as u64, after, |p, b| {
            b.copy_from_slice(&disk[p as usize..][..b.len()]);
            Ok(())
        })
        .unwrap()
        {
            seen.extend(group.parts.iter().map(|p| p.2.to_vec()));
            (after, pos) = (next, pos + group.len);
        }
        (seen, after)
    }

    #[test]
    fn a_file_that_is_used_again_never_shows_what_was_in_it_before() {
        let mut disk = vec![0; 20 * BLOCK];
        let mut end = Cursor::default();
        for round in 0..50u32 {
            let (start, mut pos, mut kept) = (end, 0, Vec::new());
            for n in 0.. {
                let payload = (round * 100 + n).to_le_bytes().repeat(1 + ((round * 7 + n) as usize * 37) % 5000);
                let g = group(vec![change(payload.clone())]);
                if pos + g.size() > disk.len() {
                    break;
                }
                let (job, after) = close(end, 1, 0, at(0, pos), g);
                put(&mut disk, &job);
                (end, pos) = (after, pos + job.len);
                kept.push(payload);
                assert_eq!(read_all(&disk, start), (kept.clone(), end));
            }
        }
    }

    #[test]
    fn reading_stops_before_the_first_damaged_group() {
        let mut disk = vec![0; 64 * BLOCK];
        let (mut end, mut pos) = (Cursor::default(), 0);
        let mut starts = Vec::new();
        for n in 0..8u8 {
            let batch = batch::build(&[(1, b"key", &vec![n; 5000])], -1, -1, -1);
            let crc = batch::Batch::check(&batch).unwrap().crc;
            let e = Entry { kind: BATCH, slot: 3, base: 40 + n as i64, len: batch.len() as u32, crc };
            let all = group(vec![(e, batch[..].into()), change(vec![n; 9])]);
            let (job, after) = close(end, 1, 0, at(0, pos), all);
            starts.push(pos);
            put(&mut disk, &job);
            (end, pos) = (after, pos + job.len);
        }
        let (seen, _) = read_all(&disk, Cursor::default());
        assert_eq!(seen.len(), 16);
        let first = batch::Batch::read(&seen[4]).unwrap();
        assert_eq!((first.base, first.count), (42, 1));
        assert!(batch::Batch::check(&seen[4]).is_ok(), "filling in the offset keeps the producer's checksum");
        // Every byte is covered: the fifth group no longer counts when one bit of it changes.
        for i in 0..HEAD + 2 * ENTRY + seen[8].len() + 9 {
            let mut hurt = disk.clone();
            hurt[starts[4] + i] ^= 4;
            assert_eq!(read_all(&hurt, Cursor::default()).0.len(), 8, "byte {i}");
        }
        disk[starts[0]..starts[0] + BLOCK].fill(0);
        assert_eq!(read_all(&disk, Cursor::default()).0.len(), 0);
    }

    #[test]
    fn batches_of_a_partition_lie_together_and_never_before_a_change() {
        let batch = |slot, base| {
            let b = batch::build(&[(1, b"", b"x")], -1, -1, -1);
            (
                Entry { kind: BATCH, slot, base, len: b.len() as u32, crc: batch::Batch::check(&b).unwrap().crc },
                b[..].into(),
            )
        };
        let all = vec![batch(2, 0), batch(1, 0), batch(2, 1), change(vec![7]), batch(2, 2), batch(1, 1)];
        let (job, _) = close(Cursor::default(), 1, 0, at(0, 0), group(all));
        let seen: Vec<_> = job.gather(usize::MAX).1.parts.iter().map(|(e, ..)| (e.kind, e.slot, e.base)).collect();
        let want = [(1, 1, 0), (1, 2, 0), (1, 2, 1), (2, 0, 0), (1, 1, 1), (1, 2, 2)];
        assert_eq!(seen, want);
    }
}
