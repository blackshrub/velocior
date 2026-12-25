//! The journal: a ring on disk that every change goes to first.
//!
//! Changes that arrive together form a group, and a group is one write. It starts at a disk block:
//!
//! ```text
//! head (48 bytes) | one entry of 24 bytes for each change | the payloads, one after the other | zeros up to the next block
//! ```
//!
//! The checksum of a group covers its head and entries. Each entry holds the checksum of its payload, which for a record batch is the one the
//! producer calculated. So the payload is never summed a second time. The head also names the checksum of the group before it. Reading the
//! journal follows that chain and stops where it breaks: at a write that never finished, or at a group from the previous round of the ring.
use crate::{
    buf::{BLOCK, Buf, blocks},
    protocol::{batch::COVERED, request::Bytes},
};
use std::{collections::VecDeque, io, sync::Arc};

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

/// Where the journal continues: after which group, at which position, and the checksum the next group has to name.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Cursor {
    pub seq: u64,
    pub pos: u64,
    pub crc: u32,
}

/// One write, ready for a writer thread.
pub struct Job {
    pub pos: u64,
    pub seq: u64,
    /// Always whole blocks.
    pub len: usize,
    head: Vec<u8>,
    payloads: Vec<Bytes>,
}

/// How long a group with this many entries and bytes of payload is on disk.
pub fn length(entries: usize, payload: usize) -> usize {
    blocks(HEAD + ENTRY * entries + payload)
}

/// Puts changes together to one write. Returns the job and the cursor after it.
pub fn close(after: Cursor, pos: u64, run: u32, time: i64, group: Vec<(Entry, Bytes)>) -> (Job, Cursor) {
    let len = length(group.len(), group.iter().map(|g| g.0.len as usize).sum());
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
    let job = Job { pos, seq, len, head: h, payloads: group.into_iter().map(|g| g.1).collect() };
    (job, Cursor { seq, pos: pos + len as u64, crc })
}

impl Job {
    /// Writes the group into `out`, which has room for exactly `len` bytes.
    pub fn fill(&self, out: &mut [u8]) {
        out[..self.head.len()].copy_from_slice(&self.head);
        let mut at = self.head.len();
        for (i, p) in self.payloads.iter().enumerate() {
            let e = entry(&self.head, i);
            let to = &mut out[at..at + p.len()];
            to.copy_from_slice(p);
            if e.kind == BATCH {
                // The first offset and the leader epoch are not part of the producer's checksum: they are for the server to fill in.
                to[..8].copy_from_slice(&e.base.to_be_bytes());
                to[12..16].copy_from_slice(&[0; 4]);
            }
            at += p.len();
        }
        out[at..].fill(0);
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
pub fn entries(group: &[u8]) -> impl Iterator<Item = (Entry, u32)> {
    let count = u64_at(group, 40) as usize;
    let mut at = HEAD + ENTRY * count;
    (0..count).map(move |i| {
        let (e, start) = (entry(group, i), at as u32);
        at += e.len as usize;
        (e, start)
    })
}

/// When the group was made.
pub fn time(group: &[u8]) -> i64 {
    u64_at(group, 24) as i64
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

/// Reads the group after `after`, if there is a complete one. `read` fills a buffer from a position on disk.
pub fn next(
    size: u64,
    after: Cursor,
    mut read: impl FnMut(u64, &mut [u8]) -> io::Result<()>,
) -> io::Result<Option<(Arc<Buf>, Cursor)>> {
    // A group that did not fit before the end of the ring went to its start.
    for pos in [after.pos, 0] {
        if pos + BLOCK as u64 > size {
            continue;
        }
        let mut first = Buf::new(BLOCK);
        read(pos, &mut first)?;
        let len = u64_at(&first, 32);
        let follows =
            u32_at(&first, 0) == MAGIC && u32_at(&first, 8) == after.crc && u64_at(&first, 16) == after.seq + 1;
        if !follows || len == 0 || !len.is_multiple_of(BLOCK as u64) || len > size - pos {
            continue;
        }
        let mut group = if len as usize == BLOCK { first } else { Buf::new(len as usize) };
        if len as usize > BLOCK {
            read(pos, &mut group)?;
        }
        if sound(&group, after) {
            let cursor = Cursor { seq: after.seq + 1, pos: pos + len, crc: u32_at(&group, 4) };
            return Ok(Some((Arc::new(group), cursor)));
        }
    }
    Ok(None)
}

/// Which part of the ring is still needed.
#[derive(Debug, Default)]
pub struct Ring {
    pub size: u64,
    /// Groups that are not in a segment yet: number, position, length. The oldest is in front.
    live: VecDeque<(u64, u64, u64)>,
    pub used: u64,
}

impl Ring {
    pub fn new(size: u64) -> Ring {
        Ring { size, live: VecDeque::new(), used: 0 }
    }

    /// Finds room for `len` bytes, best at `head`, where the last group ended. Nothing while the ring is full.
    pub fn room(&self, head: u64, len: u64) -> Option<u64> {
        let Some(&(_, tail, _)) = self.live.front() else {
            return if head + len <= self.size { Some(head) } else { (len <= self.size).then_some(0) };
        };
        if head > tail {
            if head + len <= self.size { Some(head) } else { (len <= tail).then_some(0) }
        } else {
            (head + len <= tail).then_some(head)
        }
    }

    pub fn take(&mut self, seq: u64, pos: u64, len: u64) {
        self.live.push_back((seq, pos, len));
        self.used += len;
    }

    /// Gives back every group up to and with `seq`.
    pub fn release(&mut self, seq: u64) {
        while let Some(l) = self.live.pop_front_if(|l| l.0 <= seq) {
            self.used -= l.2;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::batch;

    fn change(b: Vec<u8>) -> (Entry, Bytes) {
        (Entry { kind: CHANGE, slot: 0, base: 0, len: b.len() as u32, crc: crc32c::crc32c(&b) }, b.into())
    }

    fn put(disk: &mut [u8], job: &Job) {
        let mut b = Buf::new(job.len);
        job.fill(&mut b);
        disk[job.pos as usize..][..job.len].copy_from_slice(&b);
    }

    fn read_all(disk: &[u8], mut at: Cursor) -> (Vec<Vec<u8>>, Cursor) {
        let mut seen = Vec::new();
        while let Some((group, next)) = super::next(disk.len() as u64, at, |p, b| {
            b.copy_from_slice(&disk[p as usize..][..b.len()]);
            Ok(())
        })
        .unwrap()
        {
            for (e, start) in entries(&group) {
                seen.push(group[start as usize..][..e.len as usize].to_vec());
            }
            at = next;
        }
        (seen, at)
    }

    #[test]
    fn the_ring_goes_round_and_reads_back_what_is_still_needed() {
        let mut disk = vec![0; 20 * BLOCK];
        let (mut ring, mut at) = (Ring::new(disk.len() as u64), Cursor::default());
        let (mut kept, mut old) = (VecDeque::new(), Cursor::default());
        for n in 0..500u32 {
            let payload = n.to_le_bytes().repeat(1 + (n as usize * 37) % 5000);
            let entry = change(payload.clone());
            let len = blocks(HEAD + ENTRY + payload.len()) as u64;
            // The oldest groups move out until there is room, as the settler does.
            while ring.room(at.pos, len).is_none() {
                let (first, _): (Cursor, Vec<u8>) = kept.pop_front().unwrap();
                ring.release(first.seq);
                old = first;
            }
            let (job, after) = close(at, ring.room(at.pos, len).unwrap(), 1, 0, vec![entry]);
            ring.take(job.seq, job.pos, job.len as u64);
            put(&mut disk, &job);
            at = after;
            kept.push_back((after, payload));
            let (seen, end) = read_all(&disk, old);
            assert_eq!(end, at);
            assert_eq!(seen, kept.iter().map(|k| k.1.clone()).collect::<Vec<_>>());
        }
        assert!(ring.used <= ring.size);
    }

    #[test]
    fn reading_stops_before_the_first_damaged_group() {
        let mut disk = vec![0; 64 * BLOCK];
        let mut at = Cursor::default();
        let mut starts = Vec::new();
        for n in 0..8u8 {
            let batch = batch::build(&[(1, b"key", &vec![n; 5000])], -1, -1, -1);
            let crc = batch::Batch::check(&batch).unwrap().crc;
            let e = Entry { kind: BATCH, slot: 3, base: 40 + n as i64, len: batch.len() as u32, crc };
            let (job, after) = close(at, at.pos, 1, 0, vec![(e, batch.into()), change(vec![n; 9])]);
            starts.push(job.pos as usize);
            put(&mut disk, &job);
            at = after;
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
}
