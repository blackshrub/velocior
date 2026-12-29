//! Makes of what a fetch has brought batches that follow each other without a hole, as the log here wants them.
use crate::protocol::batch::{self, Batch, COVERED, HEAD};
use std::borrow::Cow;

const TRANSACTION: i16 = 0x10;
const CONTROL: i16 = 0x20;
/// The most offsets that one batch covers.
const WIDEST: i64 = i32::MAX as i64;
/// A hole takes no more batches than this. A larger one is a mistake, or meant to fill the memory.
const HOLE: i64 = 1000;

enum Piece<'a> {
    Whole(Batch, &'a [u8]),
    Empty(i64, i32),
}

/// `next` is where the first batch has to begin, and then where the one after the last has to. Only at the very beginning (`first`) may it begin
/// earlier. What a source has left out or aborted becomes a batch without records, and always the same one: the borders come from the source alone.
/// `aborted` are the producers of aborted transactions and where those begin.
pub fn cut<'a>(
    bytes: &'a [u8],
    next: &mut i64,
    first: bool,
    aborted: &[(i64, i64)],
) -> Result<Vec<Cow<'a, [u8]>>, &'static str> {
    let mut coming = aborted.to_vec();
    coming.sort_unstable_by_key(|a| std::cmp::Reverse(a.1));
    let (mut open, mut pieces, mut end, mut read) = (Vec::new(), Vec::new(), *next, 0);
    for (b, one) in batch::split(bytes) {
        read += one.len();
        if b.count < 1 || b.records < 0 || !(0..1 << 62).contains(&b.base) {
            return Err("a batch with offsets that cannot be");
        }
        while let Some(a) = coming.pop_if(|a| a.1 < b.end()) {
            open.push(a.0);
        }
        let mine = open.contains(&b.producer);
        let control = b.attributes & CONTROL != 0;
        // The receiver checks batches that are copied. Check the others here before a broken flag
        // or transaction marker can turn records into a gap with a fresh, valid checksum.
        let gone = control || b.records == 0 || mine && b.attributes & TRANSACTION != 0;
        if gone && crc32c::crc32c(&one[COVERED..]) != b.crc {
            return Err("a batch that is damaged");
        }
        // The key of a mark at the end of a transaction: its version, then 0 for "aborted".
        if control && batch::records(one).next().and_then(|r| r.key?.get(2..4)) == Some(&[0, 0]) {
            open.retain(|p| *p != b.producer);
        }
        if b.end() <= end {
            continue;
        }
        if b.base < end && !(first && pieces.is_empty()) {
            return Err("a batch that begins before the last one ends");
        }
        if b.base - end > HOLE * WIDEST {
            return Err("a hole that is too large");
        }
        while end < b.base {
            let count = (b.base - end).min(WIDEST);
            pieces.push(Piece::Empty(end, count as i32));
            end += count;
        }
        pieces.push(if gone { Piece::Empty(b.base, b.count) } else { Piece::Whole(b, one) });
        end = b.end();
    }
    let rest = &bytes[read..];
    if rest.get(16).is_some_and(|magic| *magic != 2) {
        return Err("records in the format from before Kafka 0.11");
    }
    // The last one may be cut off. One that is all there and still not read is damaged.
    if rest.len() >= HEAD
        && (0..=rest.len() as i64 - 12).contains(&(i32::from_be_bytes([rest[8], rest[9], rest[10], rest[11]]) as i64))
    {
        return Err("a batch that is damaged");
    }
    *next = end;
    // A batch without records goes when the first record after it does.
    let mut time = -1;
    let mut out: Vec<_> = pieces
        .iter()
        .rev()
        .map(|p| match p {
            Piece::Whole(b, one) => {
                let first = if b.stamped() || batch::marks(b).is_some() { b.max_time } else { b.first_time };
                time = if first < 0 { time } else { first };
                Cow::Borrowed(*one)
            }
            Piece::Empty(base, count) => Cow::Owned(empty(*base, *count, time)),
        })
        .collect();
    out.reverse();
    Ok(out)
}

pub fn empty(base: i64, count: i32, time: i64) -> Vec<u8> {
    let mut b = vec![0; HEAD];
    b[..8].copy_from_slice(&base.to_be_bytes());
    b[8..12].copy_from_slice(&(HEAD as i32 - 12).to_be_bytes());
    b[16] = 2;
    b[23..27].copy_from_slice(&(count - 1).to_be_bytes());
    b[27..35].copy_from_slice(&time.to_be_bytes());
    b[35..43].copy_from_slice(&time.to_be_bytes());
    // No producer, no epoch, no sequence.
    b[43..57].fill(0xff);
    let crc = crc32c::crc32c(&b[COVERED..]);
    b[17..21].copy_from_slice(&crc.to_be_bytes());
    b
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(base: i64, attributes: i16, producer: i64, records: &[(i64, &[u8], &[u8])]) -> Vec<u8> {
        let mut b = batch::build(records, producer, 0, 0);
        b[..8].copy_from_slice(&base.to_be_bytes());
        b[21..23].copy_from_slice(&attributes.to_be_bytes());
        let crc = crc32c::crc32c(&b[COVERED..]);
        b[17..21].copy_from_slice(&crc.to_be_bytes());
        b
    }

    #[test]
    fn what_is_left_out_leaves_its_offsets() {
        let two: [(i64, &[u8], &[u8]); 2] = [(70, b"k", b"v"), (90, b"k", b"w")];
        let mark = |base, producer, kind| at(base, 0x30, producer, &[(80, &[0, 0, 0, kind], b"")]);
        let (a, b) = (|base| at(base, 0x10, 5, &two), |base| at(base, 0x10, 6, &two));
        // Producer 5 aborts, producer 6 does not. After its mark producer 5 begins again.
        let all = [a(10), b(12), mark(14, 5, 0), mark(15, 6, 1), a(20), mark(22, 5, 1)].concat();
        let mut next = 8;
        let out = cut(&all, &mut next, false, &[(5, 10)]).unwrap();
        let read: Vec<_> = out.iter().map(|b| Batch::sound(b).unwrap()).collect();
        let found: Vec<_> = read.iter().map(|b| (b.base, b.end(), b.records)).collect();
        assert_eq!(
            found,
            [(8, 10, 0), (10, 12, 0), (12, 14, 2), (14, 15, 0), (15, 16, 0), (16, 20, 0), (20, 22, 2), (22, 23, 0)]
        );
        assert_eq!((next, read[0].first_time, read[7].first_time), (23, 70, -1));
        // The first time of this one says when its marks of deleted keys can go.
        let marked = at(10, 0x40, -1, &two);
        let one = cut(&marked, &mut 8, false, &[]).unwrap();
        assert_eq!(Batch::sound(&one[0]).unwrap().first_time, 90);
        // The same from the middle on, and a batch that is cut off is left for the next time.
        let mut next = 16;
        assert_eq!(cut(&all[..all.len() - 1], &mut next, false, &[(5, 10)]).unwrap(), out[5..7]);
        assert_eq!(next, 22);
    }

    #[test]
    fn a_damaged_batch_cannot_become_an_empty_one() {
        let mut bytes = at(7, 0, 5, &[(80, b"k", b"v")]);
        bytes[22] ^= CONTROL as u8;
        let mut next = 7;
        assert!(cut(&bytes, &mut next, false, &[]).is_err());
        assert_eq!(next, 7);
    }

    #[test]
    fn nothing_from_outside_is_trusted() {
        let one: [(i64, &[u8], &[u8]); 1] = [(1, b"", b"v")];
        let good = at(5, 0, -1, &[one[0]; 4]);
        for (next, first, count) in
            [(5, false, Some(1)), (7, true, Some(1)), (7, false, None), (9, false, Some(0)), (0, true, Some(2))]
        {
            assert_eq!(cut(&good, &mut { next }, first, &[]).ok().map(|o| o.len()), count, "{next}");
        }
        for (place, byte) in [(16, 1), (0, 0xff), (0, 0x3f), (23, 0xff), (57, 0x7f), (11, 0)] {
            let mut b = good.clone();
            b[place] = byte;
            assert!(cut(&b, &mut 5, false, &[]).is_err(), "{place}");
        }
        for n in 0..good.len() {
            assert_eq!(cut(&good[..n], &mut 5, false, &[]), Ok(vec![]), "{n}");
        }
        assert_eq!(cut(&at(5 * WIDEST, 0, -1, &one), &mut 5, false, &[]).unwrap().len(), 6);
    }
}
