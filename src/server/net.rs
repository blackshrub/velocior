//! Threads that own sockets. Each one splits what arrives into requests, checks the records in them, and sends the answers in the order the
//! requests came in.
use super::{Shared, talk::Talk};
use crate::{
    buf::{Buf, Bytes},
    core::{Address, Answer, Event, Peer, REQUEST, Reply, api_versions},
    journal::Hand,
    protocol::{
        error::Error,
        pieces::PIECE,
        request::{Refused, Request, respond},
    },
};
use mio::{Events, Interest, Poll, Token, Waker, net::TcpListener, net::TcpStream};
use std::{
    collections::VecDeque,
    io::{self, IoSlice, Read, Write},
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{
            AtomicU8,
            Ordering::{Relaxed, SeqCst},
        },
    },
    time::Duration,
};

const WAKE: Token = Token(usize::MAX);
const LISTEN: Token = Token(usize::MAX - 1);
/// One read from a socket takes up to this much.
const SCRATCH: usize = 256 << 10;
/// Requests from this size on go straight from the socket to where they stay.
const LARGE: usize = 16 << 10;
/// A connection gets this much attention before it is another one's turn.
const TURN: usize = 4 << 20;
/// A connection may have this many requests or bytes in work. After that the server reads no more from it until some are answered.
const REQUESTS: usize = 1024;
const BYTES: usize = 32 << 20;
/// Pieces in one write to a socket.
const PIECES: usize = 256;
/// Records shorter than this are copied next to each other instead of being sent as a piece of their own.
const COPY: usize = 1024;

/// How other threads reach a network thread.
pub struct Mail {
    post: Mutex<Post>,
    waker: Waker,
    state: AtomicU8,
}

/// What a network thread does. Whoever is called while it is awake looks through everything once more before it sleeps, so no call gets lost.
const AWAKE: u8 = 0;
const ASLEEP: u8 = 1;
const CALLED: u8 = 2;

#[derive(Default)]
pub struct Post {
    pub replies: Vec<Reply>,
    streams: Vec<TcpStream>,
}

impl Mail {
    pub fn new() -> io::Result<(Poll, Mail)> {
        let poll = Poll::new()?;
        let waker = Waker::new(poll.registry(), WAKE)?;
        Ok((poll, Mail { post: Mutex::default(), waker, state: AtomicU8::new(AWAKE) }))
    }

    pub fn post(&self, put: impl FnOnce(&mut Post)) {
        put(&mut self.post.lock().unwrap());
        self.wake();
    }

    /// Returns whether the thread was asleep.
    pub fn wake(&self) -> bool {
        let asleep = self.state.swap(CALLED, SeqCst) == ASLEEP;
        if asleep {
            let _ = self.waker.wake();
        }
        asleep
    }

    pub fn is_asleep(&self) -> bool {
        self.state.load(SeqCst) == ASLEEP
    }

    /// Returns whether somebody has called since the thread woke up. Then it must not sleep yet.
    fn sleep(&self) -> bool {
        self.state.swap(ASLEEP, SeqCst) == CALLED
    }
}

enum Piece {
    Own(Rc<Vec<u8>>, usize, usize),
    Records(Bytes, usize),
}

impl Piece {
    fn bytes(&self) -> &[u8] {
        match self {
            Piece::Own(b, from, to) => &b[*from..*to],
            Piece::Records(s, from) => &s[*from..],
        }
    }

    fn skip(&mut self, n: usize) {
        match self {
            Piece::Own(_, from, _) | Piece::Records(_, from) => *from += n,
        }
    }
}

struct Connection {
    stream: TcpStream,
    talk: Talk,
    /// Bytes that came with a request which has to wait. They wait too.
    behind: Vec<u8>,
    used: usize,
    /// The length of the next request as far as it arrived, then the request itself.
    length: Vec<u8>,
    request: Buf,
    missing: usize,
    /// The last request was a large one.
    large: bool,
    readable: bool,
    /// Bytes of requests that are not answered yet.
    working: usize,
    out: VecDeque<Piece>,
    unsent: usize,
    writable: bool,
    /// No more requests: the connection ends when the last answer is out.
    ending: bool,
    /// The client does not listen any more, or it is gone. What it has sent until then is still done.
    deaf: bool,
    gone: bool,
    queued: bool,
}

struct Net {
    shared: Arc<Shared>,
    me: u32,
    poll: Poll,
    connections: Vec<Option<Connection>>,
    free: Vec<usize>,
    /// Connections with something to do in this round.
    todo: Vec<usize>,
    events: Vec<Event>,
    hand: Hand,
    scratch: Vec<u8>,
}

pub fn run(shared: Arc<Shared>, me: u32, poll: Poll, mut listener: Option<TcpListener>) {
    if let Some(l) = &mut listener {
        poll.registry().register(l, LISTEN, Interest::READABLE).expect("the listening socket cannot be watched");
    }
    let mut net = Net {
        hand: Hand::new(shared.journal.clone()),
        shared,
        me,
        poll,
        connections: Vec::new(),
        free: Vec::new(),
        todo: Vec::new(),
        events: Vec::new(),
        scratch: vec![0; SCRATCH],
    };
    let mut events = Events::with_capacity(1024);
    let (mut again, mut next, mut replies) = (false, 0, Vec::new());
    loop {
        let shared = net.shared.clone();
        let mail = &shared.mail[me as usize];
        let called = mail.sleep();
        let post = {
            let mut p = mail.post.lock().unwrap();
            (!p.replies.is_empty() || !p.streams.is_empty()).then(|| std::mem::take(&mut *p))
        };
        let alarm = if me == 0 { shared.alarm.load(SeqCst) } else { i64::MAX };
        let wait = if called || post.is_some() || again || !net.todo.is_empty() {
            Some(Duration::ZERO)
        } else if alarm != i64::MAX {
            Some(Duration::from_millis((alarm - shared.now().steady).max(0) as u64))
        } else {
            None
        };
        if let Err(e) = net.poll.poll(&mut events, wait) {
            assert_eq!(e.kind(), io::ErrorKind::Interrupted, "waiting for sockets failed: {e}");
        }
        mail.state.store(AWAKE, SeqCst);
        for e in &events {
            match e.token() {
                WAKE => {}
                LISTEN => {
                    while let Ok((stream, _)) = listener.as_ref().unwrap().accept() {
                        next = (next + 1) % shared.mail.len();
                        if next == me as usize {
                            net.add(stream)
                        } else {
                            shared.mail[next].post(|p| p.streams.push(stream))
                        }
                    }
                }
                Token(i) => {
                    if let Some(c) = net.connections.get_mut(i).and_then(|c| c.as_mut()) {
                        c.readable |= e.is_readable() || e.is_read_closed() || e.is_error();
                        c.writable |= e.is_writable();
                        net.queue(i);
                    }
                }
            }
        }
        if let Some(post) = post {
            post.streams.into_iter().for_each(|s| net.add(s));
            replies = post.replies;
        }
        replies.drain(..).for_each(|r| net.place(r));
        let round = std::mem::take(&mut net.todo);
        for &i in &round {
            net.read(i);
        }
        // The core also runs when only time has passed, or when another thread left work.
        let time = me == 0 && shared.alarm.load(SeqCst) <= shared.now().steady;
        if time {
            shared.alarm.store(i64::MAX, SeqCst);
        }
        if time || again || !net.events.is_empty() || shared.has_work() {
            again = shared.run(&mut net.events, &mut net.hand, Some(me), &mut replies);
            replies.drain(..).for_each(|r| net.place(r));
        }
        // Whoever is on the list again has its turn with those that came on it since.
        let more = std::mem::take(&mut net.todo);
        round
            .into_iter()
            .filter(|i| !net.is_queued(*i))
            .collect::<Vec<_>>()
            .into_iter()
            .chain(more)
            .for_each(|i| net.write(i));
    }
}

impl Shared {
    /// Whether there is something to do that does not belong to a certain thread.
    fn has_work(&self) -> bool {
        self.busy.load(SeqCst) || !self.inbox.lock().unwrap().is_empty() || !self.disk.durable && self.journal.has_job()
    }
}

impl Net {
    fn add(&mut self, mut stream: TcpStream) {
        let _ = stream.set_nodelay(true);
        let (Ok(there), Ok(local)) = (stream.peer_addr(), stream.local_addr()) else { return };
        let i = self.free.pop().unwrap_or(self.connections.len());
        if self.poll.registry().register(&mut stream, Token(i), Interest::READABLE | Interest::WRITABLE).is_err() {
            return self.free.push(i);
        }
        let reached_at = (local.ip().to_canonical().to_string(), local.port() as i32);
        let peer = Peer::new(self.shared.host(there.ip()), format!("/{}", there.ip()), reached_at);
        let connection = self.shared.connections.fetch_add(1, Relaxed);
        let here = Address { thread: self.me, place: i as u32, connection, ..Default::default() };
        let connection = Connection {
            stream,
            talk: Talk::new(here, Arc::new(peer), PIECE),
            behind: Vec::new(),
            used: 0,
            length: Vec::with_capacity(4),
            request: Buf::new(0),
            missing: 0,
            large: false,
            readable: true,
            working: 0,
            out: VecDeque::new(),
            unsent: 0,
            writable: true,
            ending: false,
            deaf: false,
            gone: false,
            queued: false,
        };
        if i == self.connections.len() {
            self.connections.push(Some(connection));
        } else {
            self.connections[i] = Some(connection);
        }
        self.queue(i);
    }

    fn is_queued(&self, i: usize) -> bool {
        self.connections[i].as_ref().is_some_and(|c| c.queued)
    }

    fn queue(&mut self, i: usize) {
        if let Some(c) = &mut self.connections[i]
            && !std::mem::replace(&mut c.queued, true)
        {
            self.todo.push(i);
        }
    }

    fn remove(&mut self, i: usize) {
        if let Some(mut c) = self.connections[i].take() {
            let _ = self.poll.registry().deregister(&mut c.stream);
            self.shared.load.fetch_sub(c.working, SeqCst);
            self.free.push(i);
        }
    }

    fn read(&mut self, i: usize) {
        let Some(c) = &mut self.connections[i] else { return };
        c.queued = false;
        let mut turn = 0;
        while c.can_go_on() {
            c.talk.go_on(c.out.is_empty(), &mut self.events);
            if c.used < c.behind.len() {
                let behind = std::mem::take(&mut c.behind);
                c.used += c.split(&behind[c.used..], &self.shared, &mut self.events);
                if c.used < behind.len() {
                    c.behind = behind;
                } else {
                    c.used = 0;
                }
                continue;
            }
            if c.talk.waits() || !c.readable {
                continue;
            }
            if self.shared.load.load(SeqCst) > self.shared.memory && c.missing == 0 {
                return self.queue(i);
            }
            if turn >= TURN {
                return self.queue(i);
            }
            let result = if c.missing > 0 {
                // The rest of a large request goes where it belongs, without a detour.
                let have = c.request.len() - c.missing;
                c.stream.read(&mut c.request[have..]).map(|n| (n, n == c.missing))
            } else {
                // After a large request comes probably one more. Then only its length is read here, so that the rest can go where it belongs.
                let most = if c.large { 4 - c.length.len() } else { SCRATCH };
                c.stream.read(&mut self.scratch[..most]).map(|n| (n, n == most))
            };
            match result {
                Ok((0, _)) => c.leave(&mut self.events),
                Ok((n, full)) => {
                    turn += n;
                    // Less than asked for means the socket is empty. The next bytes raise a new event.
                    c.readable = full || cfg!(windows);
                    if c.missing == 0 {
                        let used = c.split(&self.scratch[..n], &self.shared, &mut self.events);
                        c.behind.extend_from_slice(&self.scratch[used..n]);
                    } else {
                        c.missing -= n;
                        if c.missing == 0 {
                            c.accept(&self.shared, &mut self.events);
                        }
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => c.readable = false,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => c.leave(&mut self.events),
            }
        }
        if c.gone && !c.talk.waits() && c.used == c.behind.len() {
            self.remove(i);
        }
    }

    /// Puts an answer in its place in the order of the connection.
    fn place(&mut self, r: Reply) {
        let i = r.to.place as usize;
        let Some(c) = self.connections.get_mut(i).and_then(|c| c.as_mut()).filter(|c| c.talk.id() == r.to.connection)
        else {
            return;
        };
        c.talk.answer(r.to, r.answer);
        while let Some((bytes, answer)) = c.talk.next_answer() {
            c.working -= bytes;
            self.shared.load.fetch_sub(bytes, SeqCst);
            match answer {
                Answer::Close => c.ending = true,
                Answer::Nothing => {}
                _ if c.deaf => {}
                words @ (Answer::Bytes(_) | Answer::Later(_) | Answer::Listed(_)) => {
                    let b = words.bytes().unwrap();
                    let len = b.len();
                    c.push(Piece::Own(Rc::new(b), 0, len));
                }
                Answer::Fetched(f) => {
                    let w = f.encode();
                    let (mut slices, mut at, mut own, mut pieces) =
                        (f.slices().iter(), 0, Vec::with_capacity(w.buf.len()), Vec::new());
                    for (pos, mut len) in w.gaps {
                        own.extend_from_slice(&w.buf[at..pos]);
                        at = pos;
                        while len > 0 {
                            let s = slices.next().unwrap();
                            len -= s.len();
                            if s.len() < COPY {
                                own.extend_from_slice(s);
                            } else {
                                pieces.push((own.len(), s.clone()));
                            }
                        }
                    }
                    own.extend_from_slice(&w.buf[at..]);
                    let (own, mut from) = (Rc::new(own), 0);
                    for (to, s) in pieces {
                        if to > from {
                            c.push(Piece::Own(own.clone(), from, to));
                        }
                        c.push(Piece::Records(s, 0));
                        from = to;
                    }
                    c.push(Piece::Own(own.clone(), from, own.len()));
                }
            }
        }
        self.queue(i);
    }

    fn write(&mut self, i: usize) {
        let Some(c) = &mut self.connections[i] else { return };
        while c.writable && !c.out.is_empty() {
            let mut slices = [IoSlice::new(&[]); PIECES];
            let count = c.out.len().min(PIECES);
            c.out.iter().zip(&mut slices).for_each(|(p, s)| *s = IoSlice::new(p.bytes()));
            match c.stream.write_vectored(&slices[..count]) {
                Ok(mut n) => {
                    c.unsent -= n;
                    while n > 0 || c.out.front().is_some_and(|p| p.bytes().is_empty()) {
                        let len = c.out[0].bytes().len();
                        if n < len {
                            c.out[0].skip(n);
                            break;
                        }
                        n -= len;
                        c.out.pop_front();
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => c.writable = false,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => {
                    // What it sent before may still be there to read, and after that an error.
                    c.out.clear();
                    (c.unsent, c.deaf, c.readable) = (0, true, !c.gone);
                }
            }
        }
        if c.ending && c.out.is_empty() && c.talk.working() == 0 {
            return self.remove(i);
        }
        c.queued = false;
        if c.can_go_on() {
            self.queue(i);
        }
    }
}

impl Connection {
    fn push(&mut self, p: Piece) {
        self.unsent += p.bytes().len();
        self.out.push_back(p);
    }

    /// There is no room for more until some requests are answered.
    fn is_full(&self) -> bool {
        self.talk.working() >= REQUESTS || self.working + self.unsent >= BYTES
    }

    /// Whether a request can start, or more can be read. An answer changes that, and so does a socket that takes bytes again.
    fn can_go_on(&self) -> bool {
        if self.talk.waits() {
            return self.talk.can_start(self.out.is_empty());
        }
        !self.ending && !self.is_full() && (self.used < self.behind.len() || self.readable && !self.gone)
    }

    /// The client is gone. The requests that wait here are still done, and then the connection goes too.
    fn leave(&mut self, events: &mut Vec<Event>) {
        (self.readable, self.gone, self.deaf) = (false, true, true);
        self.out.clear();
        self.unsent = 0;
        self.talk.hang_up(events);
    }

    /// Finds the requests in what arrived, until one has to wait. Returns how many bytes that took.
    fn split(&mut self, b: &[u8], shared: &Shared, events: &mut Vec<Event>) -> usize {
        let all = b.len();
        let mut b = b;
        while !b.is_empty() && !self.talk.waits() && !self.is_full() {
            let n = b.len().min(4 - self.length.len());
            self.length.extend_from_slice(&b[..n]);
            b = &b[n..];
            if self.length.len() < 4 {
                break;
            }
            let len = i32::from_be_bytes(self.length[..].try_into().unwrap());
            self.length.clear();
            // Something else than a Kafka client, or a request beyond the limit.
            if len < 8 || len as usize > REQUEST {
                self.stop(events);
                return all;
            }
            let n = b.len().min(len as usize);
            // It costs memory only as its bytes come: the system hands out a new piece when it is first touched.
            self.request = Buf::new(len as usize);
            self.large = len as usize >= LARGE;
            self.request[..n].copy_from_slice(&b[..n]);
            self.missing = len as usize - n;
            b = &b[n..];
            if self.missing == 0 {
                self.accept(shared, events);
            }
            if self.ending {
                return all;
            }
        }
        all - b.len()
    }

    /// A request is complete.
    fn accept(&mut self, shared: &Shared, events: &mut Vec<Event>) {
        let frame = Arc::new(std::mem::replace(&mut self.request, Buf::new(0)));
        let bytes = frame.len();
        match Request::read(frame) {
            Ok(request) => {
                self.working += bytes;
                shared.load.fetch_add(bytes, SeqCst);
                self.talk.ask(request, self.out.is_empty(), events);
            }
            Err(Refused::Versions { correlation }) => {
                let b = respond(&api_versions(Error::UnsupportedVersion.code()), 0, correlation).buf;
                self.talk.know(Answer::Bytes(b));
            }
            Err(Refused::Malformed) => self.stop(events),
        }
    }

    /// Nobody can tell what the client means. What it asked for before is answered, and that is all.
    fn stop(&mut self, events: &mut Vec<Event>) {
        self.ending = true;
        self.talk.hang_up(events);
    }
}
