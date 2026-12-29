//! Reading and writing the primitive types of the Kafka protocol. Reading copies nothing.

/// The longest text, as in Kafka. Older messages have no room for the length of a longer one.
const TEXT: usize = i16::MAX as usize;
/// The lists of one request may have this many entries together. That is enough to name every partition of the largest server.
const ENTRIES: usize = 1 << 19;

/// The work for the length of a text, on top of the entry it belongs to: whoever looks for a name goes through all of it. A step for each 256
/// bytes is about right, and names of the usual length cost nothing extra.
pub fn steps<'a>(text: impl Into<Option<&'a str>>) -> usize {
    text.into().map_or(0, |x| x.len() / 256)
}

/// The bytes do not follow the protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Malformed;

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct Uuid(pub [u8; 16]);

impl Uuid {
    pub const ZERO: Uuid = Uuid([0; 16]);

    /// Reads what `Display` writes.
    pub fn parse(text: &str) -> Option<Uuid> {
        let six = |c: u8| ALPHABET.iter().position(|a| *a == c).map(|n| n as u128);
        let (last, most) = text.as_bytes().split_last().filter(|_| text.len() == 22)?;
        let n = most.iter().try_fold(0, |n, c| Some(n << 6 | six(*c)?))?;
        Some(Uuid((n << 2 | six(*last)? >> 4).to_be_bytes()))
    }
}

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Kafka shows its ids as URL-safe base64.
impl std::fmt::Display for Uuid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let n = u128::from_be_bytes(self.0);
        for i in (0..22).rev() {
            // 22 characters hold 132 bits: the last one is padded with four zero bits.
            let six = if i == 0 { (n << 4) & 63 } else { (n >> (i * 6 - 4)) & 63 };
            write!(f, "{}", ALPHABET[six as usize] as char)?;
        }
        Ok(())
    }
}

impl std::fmt::Debug for Uuid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

/// Record batches inside a message.
#[derive(Debug, Clone, PartialEq)]
pub enum Records<'a> {
    Null,
    Here(&'a [u8]),
    /// Only the length is written. The bytes follow from somewhere else: see [`Writer::gaps`].
    Later(usize),
}

pub trait Message<'a>: Sized {
    const KEY: i16;
    const VERSIONS: (i16, i16);
    const FLEXIBLE: i16;
    const REQUEST: bool;
    fn decode(r: &mut Reader<'a>, v: i16) -> Result<Self, Malformed>;
    fn encode(&self, w: &mut Writer, v: i16);
}

type Read<T> = Result<T, Malformed>;

#[derive(Clone)]
pub struct Reader<'a> {
    left: &'a [u8],
    /// How many entries lists may still have, and the memory that those until now have taken.
    entries: usize,
    pub taken: usize,
    /// The work for the length of all texts until now: of those in lists, and of the others.
    pub listed: usize,
    pub alone: usize,
}

macro_rules! numbers {
    ($($name:ident $n:literal),*) => { $(pub fn $name(&mut self) -> Read<$name> { Ok($name::from_be_bytes(self.array::<$n>()?)) })* };
}

impl<'a> Reader<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Reader { left: bytes, entries: usize::MAX, taken: 0, listed: 0, alone: 0 }
    }

    /// For bytes from outside. Few of them must not turn into a lot of memory and work.
    pub fn limited(bytes: &'a [u8]) -> Self {
        Reader { entries: ENTRIES, ..Reader::new(bytes) }
    }

    pub fn left(&self) -> usize {
        self.left.len()
    }

    /// How many entries all lists had until now. Only for bytes from outside.
    pub fn entries(&self) -> usize {
        ENTRIES - self.entries
    }

    pub fn take(&mut self, n: usize) -> Read<&'a [u8]> {
        let (a, b) = self.left.split_at_checked(n).ok_or(Malformed)?;
        self.left = b;
        Ok(a)
    }

    fn array<const N: usize>(&mut self) -> Read<[u8; N]> {
        let (a, b) = self.left.split_first_chunk::<N>().ok_or(Malformed)?;
        self.left = b;
        Ok(*a)
    }

    numbers!(i8 1, i16 2, u16 2, i32 4, u32 4, i64 8, u64 8, f64 8);

    pub fn bool(&mut self) -> Read<bool> {
        Ok(self.i8()? != 0)
    }

    pub fn uuid(&mut self) -> Read<Uuid> {
        Ok(Uuid(self.array()?))
    }

    pub fn uvarint(&mut self) -> Read<u32> {
        let mut n = 0u32;
        for shift in [0, 7, 14, 21, 28] {
            let b = self.array::<1>()?[0];
            n |= ((b & 0x7f) as u32) << shift;
            if b & 0x80 == 0 {
                return Ok(n);
            }
        }
        Err(Malformed)
    }

    /// A length, where nothing at all is different from empty.
    fn length(&mut self, compact: bool, short: bool) -> Read<Option<usize>> {
        let n = match (compact, short) {
            (true, _) => self.uvarint()? as i64 - 1,
            (_, true) => self.i16()? as i64,
            _ => self.i32()? as i64,
        };
        match n {
            -1 => Ok(None),
            // Nothing in the protocol is smaller than its count, so a larger number is a lie.
            0.. if n as usize <= self.left.len() => Ok(Some(n as usize)),
            _ => Err(Malformed),
        }
    }

    pub fn maybe_str(&mut self, compact: bool) -> Read<Option<&'a str>> {
        match self.length(compact, true)? {
            None => Ok(None),
            Some(n) if n > TEXT => Err(Malformed),
            Some(n) => {
                let text = std::str::from_utf8(self.take(n)?).map_err(|_| Malformed)?;
                self.alone += steps(text);
                Ok(Some(text))
            }
        }
    }

    pub fn str(&mut self, compact: bool) -> Read<&'a str> {
        self.maybe_str(compact)?.ok_or(Malformed)
    }

    pub fn maybe_bytes(&mut self, compact: bool) -> Read<Option<&'a [u8]>> {
        match self.length(compact, false)? {
            None => Ok(None),
            Some(n) => self.take(n).map(Some),
        }
    }

    pub fn bytes(&mut self, compact: bool) -> Read<&'a [u8]> {
        self.maybe_bytes(compact)?.ok_or(Malformed)
    }

    pub fn records(&mut self, compact: bool) -> Read<Records<'a>> {
        Ok(self.maybe_bytes(compact)?.map_or(Records::Null, Records::Here))
    }

    pub fn maybe_list<T>(&mut self, compact: bool, mut item: impl FnMut(&mut Self) -> Read<T>) -> Read<Option<Vec<T>>> {
        match self.length(compact, false)? {
            None => Ok(None),
            Some(n) => {
                self.entries = self.entries.checked_sub(n).ok_or(Malformed)?;
                self.taken += n * size_of::<T>();
                let (mut all, alone) = (Vec::with_capacity(n), self.alone);
                for _ in 0..n {
                    all.push(item(self)?);
                }
                self.listed += self.alone - alone;
                self.alone = alone;
                Ok(Some(all))
            }
        }
    }

    pub fn list<T>(&mut self, compact: bool, item: impl FnMut(&mut Self) -> Read<T>) -> Read<Vec<T>> {
        self.maybe_list(compact, item)?.ok_or(Malformed)
    }

    pub fn tags(&mut self, mut each: impl FnMut(u32, &mut Self) -> Read<()>) -> Read<()> {
        for _ in 0..self.uvarint()? {
            let (tag, len) = (self.uvarint()?, self.uvarint()? as usize);
            let mut one = Reader { left: self.take(len)?, ..*self };
            each(tag, &mut one)?;
            *self = Reader { left: self.left, ..one };
        }
        Ok(())
    }

    pub fn skip_tags(&mut self) -> Read<()> {
        self.tags(|_, _| Ok(()))
    }
}

#[derive(Default)]
pub struct Writer {
    pub buf: Vec<u8>,
    /// Where bytes that are not in `buf` belong: the position in `buf` and how many bytes.
    pub gaps: Vec<(usize, usize)>,
}

macro_rules! put_numbers {
    ($($name:ident),*) => { $(pub fn $name(&mut self, x: $name) { self.buf.extend_from_slice(&x.to_be_bytes()); })* };
}

impl Writer {
    put_numbers!(i8, i16, u16, i32, u32, i64, u64, f64);

    pub fn bool(&mut self, x: bool) {
        self.buf.push(x as u8);
    }

    pub fn uuid(&mut self, x: Uuid) {
        self.buf.extend_from_slice(&x.0);
    }

    pub fn uvarint(&mut self, mut x: u32) {
        while x >= 0x80 {
            self.buf.push(x as u8 | 0x80);
            x >>= 7;
        }
        self.buf.push(x as u8);
    }

    fn length(&mut self, n: Option<usize>, compact: bool, short: bool) {
        match (compact, short) {
            (true, _) => self.uvarint(n.map_or(0, |n| n as u32 + 1)),
            (_, true) => self.i16(n.map_or(-1, |n| n as i16)),
            _ => self.i32(n.map_or(-1, |n| n as i32)),
        }
    }

    /// A text that is too long is cut, because its length would not fit in front of it.
    pub fn maybe_str(&mut self, x: Option<&str>, compact: bool) {
        let x = x.map(|x| &x[..x.floor_char_boundary(TEXT)]);
        self.length(x.map(str::len), compact, true);
        self.buf.extend_from_slice(x.unwrap_or("").as_bytes());
    }

    pub fn str(&mut self, x: &str, compact: bool) {
        self.maybe_str(Some(x), compact);
    }

    pub fn maybe_bytes(&mut self, x: Option<&[u8]>, compact: bool) {
        self.length(x.map(<[u8]>::len), compact, false);
        self.buf.extend_from_slice(x.unwrap_or(&[]));
    }

    pub fn bytes(&mut self, x: &[u8], compact: bool) {
        self.maybe_bytes(Some(x), compact);
    }

    pub fn records(&mut self, x: &Records<'_>, compact: bool) {
        match *x {
            Records::Null => self.maybe_bytes(None, compact),
            Records::Here(b) => self.bytes(b, compact),
            Records::Later(n) => {
                self.length(Some(n), compact, false);
                self.gaps.push((self.buf.len(), n));
            }
        }
    }

    pub(crate) fn items<T>(
        &mut self,
        items: impl ExactSizeIterator<Item = T>,
        compact: bool,
        mut write: impl FnMut(&mut Self, T),
    ) {
        self.length(Some(items.len()), compact, false);
        for item in items {
            write(self, item);
        }
    }

    pub fn list<T>(&mut self, x: Option<&[T]>, compact: bool, mut item: impl FnMut(&mut Self, &T)) {
        self.length(x.map(<[T]>::len), compact, false);
        x.unwrap_or(&[]).iter().for_each(|x| item(self, x));
    }
}

/// The optional fields at the end of a message.
#[derive(Default)]
pub struct Tags {
    count: u32,
    body: Writer,
}

impl Tags {
    pub fn add(&mut self, tag: u32, write: impl FnOnce(&mut Writer)) {
        let mut one = Writer::default();
        write(&mut one);
        self.count += 1;
        self.body.uvarint(tag);
        self.body.uvarint(one.buf.len() as u32);
        self.body.buf.extend_from_slice(&one.buf);
    }

    pub fn write(self, w: &mut Writer) {
        w.uvarint(self.count);
        w.buf.extend_from_slice(&self.body.buf);
    }
}
