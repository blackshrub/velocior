//! Producers that number their batches. The server remembers the last ones of each producer in each partition, so that a batch that is sent
//! again is stored once.
//!
//! Anybody can make up numbers, so there is room for some of them only. If it is full, the producer goes that is missed least: of a few
//! taken at random the one with the fewest batches, and of those the one that was silent for longest.
use crate::{
    hash::{Map, Random, Seed},
    protocol::{batch::Batch, error::Error},
};

/// How many batches are remembered. Kafka's clients rely on five.
const REMEMBERED: usize = 5;
/// How many are looked at to find the one that goes.
const SAMPLE: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Producer {
    pub slot: u64,
    pub id: i64,
    pub epoch: i16,
    pub time: i64,
    count: u8,
    batches: [(i32, i32, i64); REMEMBERED],
}

impl Producer {
    pub fn new(slot: u64, id: i64, epoch: i16, time: i64) -> Producer {
        Producer { slot, id, epoch, time, count: 0, batches: Default::default() }
    }

    /// First sequence number, number of records and first offset of its last batches.
    pub fn batches(&self) -> &[(i32, i32, i64)] {
        &self.batches[..self.count as usize]
    }

    /// Its epoch and the number of its last record, if there was one.
    pub fn last(&self) -> Option<(i16, i32)> {
        let (first, count, _) = *self.batches().last().filter(|b| b.1 > 0)?;
        Some((self.epoch, ((first as i64 + count as i64 - 1) & i32::MAX as i64) as i32))
    }

    pub fn add(&mut self, batch: (i32, i32, i64)) {
        if self.count as usize == REMEMBERED {
            self.batches.rotate_left(1);
            self.count -= 1;
        }
        self.batches[self.count as usize] = batch;
        self.count += 1;
    }
}

pub struct Producers {
    /// Without gaps, so that one can be taken at random.
    list: Vec<Producer>,
    places: Map<(u64, i64), u32>,
    most: usize,
}

impl Producers {
    pub fn new(seed: Seed, most: usize) -> Producers {
        Producers { list: Vec::new(), places: Map::with_hasher(seed), most }
    }

    pub fn all(&self) -> &[Producer] {
        &self.list
    }

    /// The epoch with which a producer stored something in a partition last.
    pub fn epoch(&self, slot: u64, producer: i64) -> Option<i16> {
        self.places.get(&(slot, producer)).map(|i| self.list[*i as usize].epoch)
    }

    /// Whether a producer may add this batch to a partition. Returns the first offset if it is there already.
    pub fn check(&self, slot: u64, b: &Batch) -> Result<Option<i64>, Error> {
        if b.producer < 0 {
            return Ok(None);
        }
        let Some(p) = self.places.get(&(slot, b.producer)).map(|i| &self.list[*i as usize]) else { return Ok(None) };
        if b.epoch != p.epoch {
            return if b.epoch < p.epoch {
                Err(Error::InvalidProducerEpoch)
            } else if b.sequence != 0 {
                Err(Error::OutOfOrderSequence)
            } else {
                Ok(None)
            };
        }
        if let Some(same) = p.batches().iter().find(|x| (x.0, x.1) == (b.sequence, b.count)) {
            return Ok(Some(same.2));
        }
        let last = p.batches().last().map(|x| ((x.0 as i64 + x.1 as i64) & i32::MAX as i64) as i32);
        if last.is_none_or(|next| next == b.sequence) { Ok(None) } else { Err(Error::OutOfOrderSequence) }
    }

    /// Remembers a batch. Its first offset has to be set.
    pub fn took(&mut self, slot: u64, b: &Batch, time: i64, random: &mut Random) {
        if b.producer < 0 {
            return;
        }
        let i = match self.places.get(&(slot, b.producer)) {
            Some(i) => *i as usize,
            None => {
                self.put(Producer::new(slot, b.producer, b.epoch, time), random);
                self.list.len() - 1
            }
        };
        let p = &mut self.list[i];
        if p.epoch != b.epoch {
            (p.epoch, p.count) = (b.epoch, 0);
        }
        p.time = time;
        p.add((b.sequence, b.count, b.base));
    }

    /// Remembers which batch comes next from a producer whose first one was refused, because there was no space. Those behind it can be on their way
    /// already, and as soon as there is space again, one of them would be taken for the first.
    pub fn refused(&mut self, slot: u64, b: &Batch, time: i64, random: &mut Random) {
        if b.producer >= 0 && !self.places.contains_key(&(slot, b.producer)) {
            let mut p = Producer::new(slot, b.producer, b.epoch, time);
            // One without records, right before it.
            p.add((b.sequence, 0, -1));
            self.put(p, random);
        }
    }

    /// Adds one that is not there yet.
    pub fn put(&mut self, p: Producer, random: &mut Random) {
        if self.list.len() >= self.most {
            let any = (0..SAMPLE).map(|_| random.below(self.list.len() as u64) as usize);
            if let Some(i) = any.min_by_key(|i| (self.list[*i].count, self.list[*i].time)) {
                self.remove(i);
            }
        }
        self.places.insert((p.slot, p.id), self.list.len() as u32);
        self.list.push(p);
    }

    fn remove(&mut self, i: usize) {
        let old = self.list.swap_remove(i);
        self.places.remove(&(old.slot, old.id));
        if let Some(moved) = self.list.get(i) {
            self.places.insert((moved.slot, moved.id), i as u32);
        }
    }

    /// Forgets everything that is not wanted any more.
    pub fn keep(&mut self, wanted: impl Fn(&Producer) -> bool) {
        for i in (0..self.list.len()).rev() {
            if !wanted(&self.list[i]) {
                self.remove(i);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::batch::build;

    #[test]
    fn strangers_do_not_push_out_a_producer_that_works() {
        let (mut all, mut random) = (Producers::new(Seed(1), 100), Random(1));
        let batch = |producer, sequence| Batch::check(&build(&[(0, b"", b"x")], producer, 0, sequence)).unwrap();
        (0..5).for_each(|n| all.took(1, &batch(7, n), 0, &mut random));
        (100..100_000).for_each(|id| all.took(2, &batch(id, 0), id, &mut random));
        assert_eq!(all.all().len(), 100);
        assert_eq!(all.places.len(), 100);
        assert_eq!(all.check(1, &batch(7, 2)), Ok(Some(0)));
        assert_eq!(all.check(1, &batch(7, 9)), Err(Error::OutOfOrderSequence));
        all.keep(|p| p.slot == 1);
        assert_eq!((all.all().len(), all.places.len()), (1, 1));
        assert_eq!(all.check(1, &batch(7, 5)), Ok(None));
    }

    #[test]
    fn nothing_comes_before_a_batch_that_was_refused() {
        let (mut all, mut random) = (Producers::new(Seed(1), 100), Random(1));
        let batch = |sequence| Batch::check(&build(&[(0, b"", b"x")], 7, 0, sequence)).unwrap();
        // Kafka also takes any number from a producer that it does not know, because it forgets them after a while.
        assert_eq!(all.check(1, &batch(4)), Ok(None));
        (4..6).for_each(|n| all.refused(1, &batch(n), 0, &mut random));
        assert_eq!(all.check(1, &batch(5)), Err(Error::OutOfOrderSequence));
        for n in 4..6 {
            assert_eq!(all.check(1, &batch(n)), Ok(None));
            all.took(1, &batch(n), 0, &mut random);
            all.refused(1, &batch(n + 1), 0, &mut random);
            assert_eq!(all.check(1, &batch(n)), Ok(Some(0)));
        }
    }
}
