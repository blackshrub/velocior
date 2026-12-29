//! Records on their way to a client: in the memory of this program, or in a file.
use crate::{
    buf::{Buf, Bytes},
    protocol::batch,
};
use std::{io, ops::Range, sync::Arc};

/// A file with records.
pub trait Source: Send + Sync {
    fn copy(&self, at: u64, out: &mut [u8]) -> io::Result<()>;
    /// Whether the system has all of this part in its memory.
    fn is_near(&self, part: &Range<u64>) -> bool;
    /// The system can send records from there.
    fn file(&self) -> Option<&std::fs::File>;
}

/// Records that go to a client right from their file. This program never has them in its own memory.
#[derive(Clone)]
pub struct Part {
    /// As long as somebody has this, the file is not used for anything else.
    file: Arc<dyn Source>,
    at: u64,
    len: usize,
    records: i64,
}

impl Part {
    pub fn new(file: Arc<dyn Source>, at: u64, len: usize, records: i64) -> Part {
        Part { file, at, len, records }
    }

    pub fn place(&self) -> (Option<&std::fs::File>, u64, usize) {
        (self.file.file(), self.at, self.len)
    }

    pub fn skip(&mut self, n: usize) {
        (self.at, self.len) = (self.at + n as u64, self.len - n);
    }

    #[allow(clippy::len_without_is_empty)]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Takes its first bytes off.
    pub fn split(&mut self, n: usize) -> Part {
        let first = Part { len: n.min(self.len), ..self.clone() };
        self.skip(first.len);
        first
    }

    /// Whether nobody has to wait for the disk to send so many of its bytes.
    pub fn is_near(&self, n: usize) -> bool {
        self.file.is_near(&(self.at..self.at + n.min(self.len) as u64))
    }

    /// For whoever cannot send them from there.
    pub fn read(&self) -> io::Result<Bytes> {
        let mut buf = Buf::new(self.len);
        self.file.copy(self.at, &mut buf)?;
        Ok(Bytes::new(&Arc::new(buf), 0, self.len))
    }
}

/// Records on their way to a client.
#[derive(Clone)]
pub enum Slice {
    Here(Bytes),
    There(Part),
}

impl Slice {
    #[allow(clippy::len_without_is_empty)]
    pub fn len(&self) -> usize {
        match self {
            Slice::Here(b) => b.len(),
            Slice::There(p) => p.len,
        }
    }

    /// All of its bytes in memory. Those in a file can be read from the disk for that.
    pub fn read(&self) -> io::Result<Bytes> {
        match self {
            Slice::Here(b) => Ok(b.clone()),
            Slice::There(p) => p.read(),
        }
    }

    /// The offset after the last record. A piece of a file begins exactly at `start`, the offset that somebody asked for.
    pub fn end(&self, start: i64) -> i64 {
        match self {
            Slice::Here(b) => batch::split(b).last().map_or(start, |(b, _)| b.end()),
            Slice::There(p) => start + p.records,
        }
    }

    /// How many records there are.
    pub fn records(&self) -> i64 {
        match self {
            Slice::Here(b) => batch::split(b).map(|(b, _)| b.end() - b.base).sum(),
            Slice::There(p) => p.records,
        }
    }
}
