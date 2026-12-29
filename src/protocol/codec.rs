//! The four ways in which clients compress the records of a batch. The server stores what they send as it is. It opens a batch only when it has to know the
//! keys, for a compacted topic.
//!
//! A few bytes can stand for gigabytes. So nothing here makes room for what a batch says about its size: the bytes come out as a stream, and the reader
//! decides how many of them it wants.
use super::error::Error;
use flate2::{Compression, bufread::MultiGzDecoder, write::GzEncoder};
use lz4_flex::frame::{BlockMode, BlockSize, FrameDecoder, FrameEncoder, FrameInfo};
use std::io::{self, BufRead, BufReader, ErrorKind::InvalidData, Read, Write};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Codec {
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

impl Codec {
    pub const ALL: [Codec; 4] = [Codec::Gzip, Codec::Snappy, Codec::Lz4, Codec::Zstd];

    /// The one that the attributes of a batch name, or nothing if it is not compressed.
    pub fn of(attributes: i16) -> Result<Option<Codec>, Error> {
        Ok(Some(match attributes & 7 {
            0 => return Ok(None),
            1 => Codec::Gzip,
            2 => Codec::Snappy,
            3 => Codec::Lz4,
            4 => Codec::Zstd,
            _ => return Err(Error::InvalidRecord),
        }))
    }

    /// Compresses in the form that Kafka's own client writes, because every other one can read that.
    pub fn pack(self, b: &[u8]) -> io::Result<Vec<u8>> {
        let mut o = Packer::new(Some(self), Vec::new())?;
        o.write_all(b)?;
        o.finish()
    }
}

/// Compresses what it gets, behind the bytes that are there already.
pub enum Packer {
    Plain(Vec<u8>),
    Gzip(GzEncoder<Vec<u8>>),
    /// What is done, and the next block.
    Snappy(Vec<u8>, Vec<u8>),
    Lz4(FrameEncoder<Vec<u8>>),
    Zstd(zstd::stream::write::Encoder<'static, Vec<u8>>),
}

impl Packer {
    pub fn new(codec: Option<Codec>, mut o: Vec<u8>) -> io::Result<Packer> {
        Ok(match codec {
            None => Packer::Plain(o),
            Some(Codec::Gzip) => Packer::Gzip(GzEncoder::new(o, Compression::default())),
            Some(Codec::Snappy) => {
                o.extend_from_slice(FRAMED);
                o.extend_from_slice(&[0, 0, 0, 1, 0, 0, 0, 1]);
                Packer::Snappy(o, Vec::with_capacity(BLOCK))
            }
            Some(Codec::Lz4) => {
                // Kafka's client refuses blocks that need the one before.
                let info = FrameInfo::new().block_mode(BlockMode::Independent).block_size(BlockSize::Max64KB);
                Packer::Lz4(FrameEncoder::with_frame_info(info, o))
            }
            Some(Codec::Zstd) => Packer::Zstd(zstd::stream::write::Encoder::new(o, zstd::DEFAULT_COMPRESSION_LEVEL)?),
        })
    }

    pub fn finish(mut self) -> io::Result<Vec<u8>> {
        if let Packer::Snappy(o, block) = &mut self {
            put_block(o, block)?;
        }
        Ok(match self {
            Packer::Plain(o) | Packer::Snappy(o, _) => o,
            Packer::Gzip(o) => o.finish()?,
            Packer::Lz4(o) => o.finish()?,
            Packer::Zstd(o) => o.finish()?,
        })
    }
}

fn put_block(o: &mut Vec<u8>, block: &mut Vec<u8>) -> io::Result<()> {
    if !block.is_empty() {
        let one = snap::raw::Encoder::new().compress_vec(block)?;
        o.extend_from_slice(&(one.len() as u32).to_be_bytes());
        o.extend_from_slice(&one);
        block.clear();
    }
    Ok(())
}

impl Write for Packer {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        match self {
            Packer::Plain(o) => o.write(b),
            Packer::Gzip(o) => o.write(b),
            Packer::Snappy(o, block) => {
                let n = b.len().min(BLOCK - block.len());
                block.extend_from_slice(&b[..n]);
                if block.len() == BLOCK {
                    put_block(o, block)?;
                }
                Ok(n)
            }
            Packer::Lz4(o) => o.write(b),
            Packer::Zstd(o) => o.write(b),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The records of a batch as they were before somebody compressed them.
pub enum Opened<'a> {
    Plain(&'a [u8]),
    Packed(BufReader<Box<dyn Read + 'a>>),
}

/// Opens what stands behind the header of a batch.
pub fn open(codec: Option<Codec>, b: &[u8]) -> io::Result<Opened<'_>> {
    let all: Box<dyn Read> = match codec {
        None => return Ok(Opened::Plain(b)),
        Some(Codec::Gzip) => Box::new(MultiGzDecoder::new(b)),
        Some(Codec::Snappy) => Box::new(Snappy::new(b)),
        Some(Codec::Lz4) => Box::new(FrameDecoder::new(b)),
        Some(Codec::Zstd) => Box::new(zstd::stream::read::Decoder::with_buffer(b)?),
    };
    // No client can take more: the length of the records is a number of 32 bits everywhere.
    Ok(Opened::Packed(BufReader::new(Box::new(all.take(i32::MAX as u64)))))
}

impl Read for Opened<'_> {
    fn read(&mut self, to: &mut [u8]) -> io::Result<usize> {
        match self {
            Opened::Plain(b) => b.read(to),
            Opened::Packed(b) => b.read(to),
        }
    }
}

impl BufRead for Opened<'_> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        match self {
            Opened::Plain(b) => Ok(b),
            Opened::Packed(b) => b.fill_buf(),
        }
    }

    fn consume(&mut self, n: usize) {
        match self {
            Opened::Plain(b) => b.consume(n),
            Opened::Packed(b) => b.consume(n),
        }
    }
}

/// How the blocks of Kafka's client begin. Behind it stand two numbers for its version, and then every block with its length.
const FRAMED: &[u8] = b"\x82SNAPPY\0";
/// The bytes in one of its blocks.
const BLOCK: usize = 32 << 10;

/// Snappy itself only knows blocks. Kafka's client puts many of them behind each other, librdkafka sends a single one with nothing around it.
struct Snappy<'a> {
    left: &'a [u8],
    framed: bool,
    block: Vec<u8>,
    given: usize,
}

impl<'a> Snappy<'a> {
    fn new(b: &'a [u8]) -> Snappy<'a> {
        let framed = b.len() >= 16 && b.starts_with(FRAMED);
        Snappy { left: if framed { &b[16..] } else { b }, framed, block: Vec::new(), given: 0 }
    }

    fn next(&mut self) -> io::Result<()> {
        let mut len = self.left.len();
        if self.framed {
            let (n, rest) = self.left.split_first_chunk().ok_or(InvalidData)?;
            (len, self.left) = (u32::from_be_bytes(*n) as usize, rest);
        }
        let (one, rest) = self.left.split_at_checked(len).ok_or(InvalidData)?;
        let size = snap::raw::decompress_len(one)?;
        // Three bytes never stand for more than 64. A block that says so is broken, and nobody makes room for it.
        if size / 64 > one.len() / 3 + 1 {
            return Err(InvalidData.into());
        }
        self.block.resize(size, 0);
        snap::raw::Decoder::new().decompress(one, &mut self.block)?;
        (self.left, self.given) = (rest, 0);
        Ok(())
    }
}

impl Read for Snappy<'_> {
    fn read(&mut self, to: &mut [u8]) -> io::Result<usize> {
        while self.given == self.block.len() && !self.left.is_empty() {
            self.next()?;
        }
        let n = (&self.block[self.given..]).read(to)?;
        self.given += n;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::Random;

    fn opened(codec: Codec, b: &[u8]) -> io::Result<Vec<u8>> {
        let mut all = Vec::new();
        open(Some(codec), b)?.read_to_end(&mut all).map(|_| all)
    }

    #[test]
    fn what_was_packed_comes_out_again() {
        let mut random = Random(1);
        for codec in Codec::ALL {
            for len in [0, 1, 100, 32 << 10, (32 << 10) + 1, 300_000] {
                let b: Vec<u8> = (0..len).map(|i| if i % 3 == 0 { random.draw() as u8 } else { b'a' }).collect();
                let packed = codec.pack(&b).unwrap();
                assert!(opened(codec, &packed).unwrap() == b, "{codec:?} {len}");
                assert!(len < 1000 || packed.len() < len * 3 / 4, "{codec:?} {len}: {}", packed.len());
            }
        }
    }

    /// librdkafka sends one block of snappy with nothing around it, and some clients write gzip in several parts.
    #[test]
    fn other_clients_write_other_forms() {
        let text = b"one and one and one and one and one".repeat(3000);
        assert!(opened(Codec::Snappy, &snap::raw::Encoder::new().compress_vec(&text).unwrap()).unwrap() == text);
        let two = [Codec::Gzip.pack(b"one ").unwrap(), Codec::Gzip.pack(b"two").unwrap()].concat();
        assert_eq!(opened(Codec::Gzip, &two).unwrap(), b"one two");
        let linked = FrameInfo::new().block_mode(BlockMode::Linked).block_checksums(true).content_checksum(true);
        let mut o = FrameEncoder::with_frame_info(linked, Vec::new());
        o.write_all(&text).unwrap();
        assert!(opened(Codec::Lz4, &o.finish().unwrap()).unwrap() == text);
    }

    /// Whatever arrives ends with an error or with some bytes, never with a crash.
    #[test]
    fn broken_bytes_do_no_harm() {
        let mut random = Random(2);
        let text = b"a key and a value, ".repeat(100);
        for codec in Codec::ALL {
            let good = codec.pack(&text).unwrap();
            for n in 0..good.len() {
                assert!(opened(codec, &good[..n]).map_or(true, |b| text.starts_with(&b)), "{codec:?} cut at {n}");
            }
            for _ in 0..1000 {
                let mut bad = good.clone();
                for _ in 0..1 + random.draw() % 3 {
                    let i = random.draw() as usize % bad.len();
                    bad[i] = random.draw() as u8;
                }
                let _ = open(Some(codec), &bad).map(|all| io::copy(&mut all.take(1 << 20), &mut io::sink()));
            }
        }
        // A block of ten bytes that says it holds 4 GB.
        assert!(opened(Codec::Snappy, &[0xff, 0xff, 0xff, 0xff, 0x0f, 0, 0, 0, 0, 0]).is_err());
    }

    /// 64 MB in a few KB: whoever stops reading early has no work with the rest.
    #[test]
    fn a_bomb_only_costs_what_is_read() {
        let packed = zstd::stream::encode_all(io::repeat(0).take(64 << 20), 1).unwrap();
        assert!(packed.len() < 20_000);
        assert_eq!(
            io::copy(&mut open(Some(Codec::Zstd), &packed).unwrap().take(1 << 20), &mut io::sink()).unwrap(),
            1 << 20
        );
    }
}
