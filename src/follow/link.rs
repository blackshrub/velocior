//! A connection as a client has it: questions go out, their answers come back in the same order.
use crate::protocol::{
    messages::{SaslHandshakeRequest, SaslHandshakeResponse},
    request,
    wire::Message,
};
use std::{
    io::{self, ErrorKind::*, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    time::Duration,
};

/// No answer is longer. A fetch brings a few megabytes, or a single batch that is larger.
const LONGEST: u64 = 128 << 20;

pub struct Link {
    stream: TcpStream,
    said: i32,
    heard: i32,
}

pub fn wrong(what: impl Into<String>) -> io::Error {
    io::Error::new(InvalidData, what.into())
}

impl Link {
    pub fn new(address: &str) -> io::Result<Link> {
        let mut last = io::Error::new(NotFound, "the name leads to no address");
        for a in address.to_socket_addrs()? {
            match TcpStream::connect_timeout(&a, Duration::from_secs(10)) {
                Ok(stream) => {
                    stream.set_nodelay(true)?;
                    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
                    stream.set_write_timeout(Some(Duration::from_secs(30)))?;
                    return Ok(Link { stream, said: 0, heard: 0 });
                }
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    /// To the server of this process itself. If its clients have to sign in, `word` does that here, see `Talk::begin`. If not, it answers that
    /// there is nothing to sign in to.
    pub fn home(address: &str, word: &str) -> io::Result<Link> {
        let (mut link, mut buf) = (Link::new(address)?, Vec::new());
        link.say(&SaslHandshakeRequest { mechanism: word }, 1)?;
        link.hear::<SaslHandshakeResponse<'_>>(&mut buf, 1)?;
        Ok(link)
    }

    pub fn say<'a>(&mut self, message: &impl Message<'a>, version: i16) -> io::Result<()> {
        self.stream.write_all(&request::ask(message, version, self.said, "velocior-follow"))?;
        self.said = self.said.wrapping_add(1);
        Ok(())
    }

    /// The next answer, read into `buf`. The memory for it grows with what arrives, not with the length it claims.
    pub fn hear<'a, M: Message<'a>>(&mut self, buf: &'a mut Vec<u8>, version: i16) -> io::Result<M> {
        let mut len = [0; 4];
        self.stream.read_exact(&mut len)?;
        let len = u32::from_be_bytes(len) as u64;
        if len > LONGEST {
            return Err(wrong(format!("an answer of {len} bytes is too long")));
        }
        buf.clear();
        if (&self.stream).take(len).read_to_end(buf)? as u64 != len {
            return Err(UnexpectedEof.into());
        }
        match request::hear(buf, version) {
            Ok((number, message)) if number == self.heard => {
                self.heard = number.wrapping_add(1);
                super::progress();
                Ok(message)
            }
            _ => Err(wrong("an answer that cannot be read")),
        }
    }
}
