//! Threads that own sockets. Each one splits what arrives into requests, checks the records in them, and sends the answers in the order the
//! requests came in.
use super::{
    Shared,
    files::pass,
    nap::{Naps, is_quiet},
    tls::{EXTRA, RECORD, Session},
};
use crate::{
    buf::{Buf, Bytes},
    core::{Address, Answer, Event, Peer, REQUEST, Reply},
    front::{Front, Helped, Slow, State, talk::Talk},
    journal::Hand,
    protocol::request::Refused,
    slice::{Part, Slice},
    turns::Turns,
};
use mio::{Events, Interest, Poll, Token, Waker, net::TcpListener, net::TcpStream};
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, VecDeque},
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
/// The port for encrypted connections.
const SECURE: Token = Token(usize::MAX - 2);
/// One read from a socket takes up to this much.
const SCRATCH: usize = 256 << 10;
/// Requests from this size on go straight from the socket to where they stay.
const LARGE: usize = 16 << 10;
/// A connection may read this much before it is another one's turn.
const TURN: usize = 4 << 20;
/// And it may write this much. That takes about 0.1 ms, and what the others have sent meanwhile waits for it.
const WRITES: usize = 512 << 10;
/// All connections together may read for this long before what they said is looked at, and write as long. Like the front, this counts in steps
/// of about a quarter of a microsecond: some for each call, and one for so many bytes.
const ROUND: usize = 4000;
const CALL: usize = 8;
const BYTES_PER_STEP: usize = 2048;
/// The nanoseconds of a step.
const STEP: u128 = 250;
/// What a turn costs besides, in steps: to wake up for it, and to pass on what was said.
const WAY: usize = 40;
/// A client is expected to ask again within so many milliseconds.
const AGAIN: i64 = 100;
/// To agree on keys takes about as long as to read so many bytes.
const HANDSHAKE: usize = 1 << 20;
/// A connection may have this many requests or bytes in work. After that the server reads no more from it until some are answered.
const REQUESTS: usize = 1024;
const BYTES: usize = 32 << 20;
/// Pieces in one write to a socket.
const PIECES: usize = 256;
/// So much of a file goes to a socket with one call.
const LOAD: usize = 1 << 20;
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
    /// In the order they came. A request begins before there is any reply to it.
    /// How long each of them has taken counts for the client.
    pub helped: Vec<(Helped, Duration)>,
    /// New connections, and whether they are encrypted.
    streams: Vec<(TcpStream, bool)>,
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

    /// For a thread that gets nothing but replies: sleeps until one comes or a socket has something to say, at most for this time.
    pub fn wait(&self, poll: &mut Poll, events: &mut Events, most: Option<Duration>) -> Vec<Reply> {
        let called = self.sleep();
        let replies = std::mem::take(&mut self.post.lock().unwrap().replies);
        let wait = if called || !replies.is_empty() { Some(Duration::ZERO) } else { most };
        if let Err(e) = poll.poll(events, wait) {
            assert_eq!(e.kind(), io::ErrorKind::Interrupted, "waiting for sockets failed: {e}");
        }
        self.state.store(AWAKE, SeqCst);
        replies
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
    File(Part),
    /// Encrypted already. Its place in the order is fixed, so it is always in front of everything that is not.
    Sealed(Vec<u8>, usize),
    /// So many bytes that are not back from the disk yet.
    Away(usize),
}

impl Piece {
    /// None if they are not in the memory of this program.
    fn bytes(&self) -> Option<&[u8]> {
        match self {
            Piece::Own(b, from, to) => Some(&b[*from..*to]),
            Piece::Records(s, from) => Some(&s[*from..]),
            Piece::Sealed(b, from) => Some(&b[*from..]),
            Piece::File(_) | Piece::Away(_) => None,
        }
    }

    fn len(&self) -> usize {
        match self {
            Piece::File(p) => p.len(),
            Piece::Away(n) => *n,
            other => other.bytes().map_or(0, |b| b.len()),
        }
    }

    fn skip(&mut self, n: usize) {
        match self {
            Piece::Own(_, from, _) | Piece::Records(_, from) | Piece::Sealed(_, from) => *from += n,
            Piece::File(p) => p.skip(n),
            Piece::Away(_) => unreachable!("nobody has it yet"),
        }
    }
}

/// Sends as much of these pieces as the socket takes with one call, but no more than `most`.
fn send(to: &mut TcpStream, out: &mut VecDeque<Piece>, most: usize) -> io::Result<usize> {
    if let Piece::File(p) = &out[0] {
        let (file, at, len) = p.place();
        let result = file.map_or(Err(io::ErrorKind::Unsupported.into()), |f| pass(f, at, len.min(LOAD).min(most), to));
        let Err(e) = result else { return result };
        // Not every file system can do that.
        if !matches!(e.kind(), io::ErrorKind::Unsupported | io::ErrorKind::InvalidInput) {
            return Err(e);
        }
        out[0] = Piece::Records(p.read()?, 0);
    }
    // Nearly always it is one short answer.
    if out.len() == 1 {
        let bytes = out[0].bytes().unwrap();
        return to.write(&bytes[..bytes.len().min(most)]);
    }
    let (mut slices, mut left) = (Vec::with_capacity(out.len().min(PIECES)), most);
    for b in out.iter().take(PIECES).map_while(|p| p.bytes()) {
        let part = &b[..b.len().min(left)];
        slices.push(IoSlice::new(part));
        left -= part.len();
        if left == 0 {
            break;
        }
    }
    #[cfg(target_os = "linux")]
    if slices.len() < out.len() {
        use std::os::fd::AsRawFd;
        // SAFETY: zeros are good for all its fields, and it describes memory that is borrowed for the whole call.
        let n = unsafe {
            let mut all: libc::msghdr = std::mem::zeroed();
            (all.msg_iov, all.msg_iovlen) = (slices.as_ptr() as *mut _, slices.len());
            // More comes right after this, so it does not have to go out as a short packet.
            libc::sendmsg(to.as_raw_fd(), &all, libc::MSG_NOSIGNAL | libc::MSG_MORE)
        };
        return if n < 0 { Err(io::Error::last_os_error()) } else { Ok(n as usize) };
    }
    to.write_vectored(&slices)
}

/// So many bytes have gone.
fn skip(out: &mut VecDeque<Piece>, mut n: usize) {
    while n > 0 || out.front().is_some_and(|p| p.len() == 0) {
        let len = out[0].len();
        if n < len {
            out[0].skip(n);
            break;
        }
        n -= len;
        out.pop_front();
    }
}

struct Connection {
    stream: TcpStream,
    /// Only if it is encrypted.
    tls: Option<Box<Session>>,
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
    /// It is on the list of those who have something to do in the next round.
    queued: bool,
    /// It waits for its turn to read, or to write.
    waits: [bool; 2],
}

/// The largest request of a client that has not signed in yet.
const STRANGER: usize = 8 << 10;
/// So many milliseconds pass until a client hears that its sign-in failed.
const PAUSE: i64 = 100;

const READ: usize = 0;
const WRITE: usize = 1;

const KEYS: usize = 0;
const NAME: usize = 1;

struct Net {
    shared: Arc<Shared>,
    me: u32,
    poll: Poll,
    connections: Vec<Option<Connection>>,
    free: Vec<usize>,
    /// Connections with something to do in this round.
    todo: Vec<usize>,
    /// Those that a round had no time for, first the ones that read and then the ones that write. The addresses they come from take turns.
    waiting: [Turns<usize>; 2],
    /// Connections in the order they came, first those that need keys and then those that have to sign in: until when, their places and their
    /// numbers.
    young: [VecDeque<(i64, usize, u64)>; 2],
    /// Sign-ins that failed, in their order: when the client hears it.
    late: VecDeque<(i64, Reply)>,
    /// Connections that have used more than they may: until when they are quiet, their places and their numbers.
    quiet: BinaryHeap<Reverse<(i64, usize, u64)>>,
    front: Front,
    hand: Hand,
    scratch: Vec<u8>,
    bill: Bill,
}

/// What the steps of a round really take. They only say who gets how much of the time, which is enough to be fair. A limit for time needs the clock.
#[derive(Default)]
struct Bill {
    /// All steps of this round, and those of the connections whose time is limited, with their places.
    all: usize,
    timed: Vec<(usize, usize)>,
    /// How long this thread had worked when the round began. Only a thread with such connections looks at the clock, and until this time.
    worked: Option<Duration>,
    until: i64,
}

impl Bill {
    /// Notes the steps of a turn, and lets the client pay for them.
    fn note(&mut self, i: usize, steps: usize, talk: &mut Talk) {
        self.all += WAY + steps;
        talk.count(steps as isize);
        if talk.is_timed() {
            self.timed.push((i, WAY + steps));
        }
    }
}

pub fn run(shared: Arc<Shared>, front: Front, me: u32, poll: Poll, mut listeners: [Option<TcpListener>; 2]) {
    for (l, token) in listeners.iter_mut().zip([LISTEN, SECURE]).filter_map(|(l, t)| Some((l.as_mut()?, t))) {
        poll.registry().register(l, token, Interest::READABLE).expect("the listening socket cannot be watched");
    }
    let mut net = Net {
        hand: Hand::new(shared.journal.clone()),
        me,
        poll,
        connections: Vec::new(),
        free: Vec::new(),
        todo: Vec::new(),
        waiting: [(); 2].map(|_| Turns::new(shared.seed, 0)),
        young: Default::default(),
        late: VecDeque::new(),
        quiet: BinaryHeap::new(),
        front,
        scratch: vec![0; SCRATCH],
        shared,
        bill: Bill::default(),
    };
    let mut events = Events::with_capacity(1024);
    let mut naps = Naps::default();
    let (mut again, mut next, mut replies) = (false, 0, Vec::new());
    loop {
        let shared = net.shared.clone();
        let mail = &shared.mail[me as usize];
        let called = mail.sleep();
        let post = {
            let mut p = mail.post.lock().unwrap();
            let empty = p.replies.is_empty() && p.helped.is_empty() && p.streams.is_empty();
            (!empty).then(|| std::mem::take(&mut *p))
        };
        let alarm = if me == 0 { shared.alarm.load(SeqCst) } else { i64::MAX };
        let alarm = alarm.min(net.limit()).min(net.turn_away()).min(net.wake());
        let more = !net.todo.is_empty() || net.waiting.iter().any(|w| !w.is_empty());
        let wait = if called || post.is_some() || again || more {
            Some(Duration::ZERO)
        } else if alarm != i64::MAX {
            Some(Duration::from_millis((alarm - shared.now().steady).max(0) as u64))
        } else {
            None
        };
        if wait == Some(Duration::ZERO) {
            naps.go_on(shared.clock.elapsed());
        } else {
            naps.nap(|| shared.clock.elapsed(), wait, |time| is_quiet(&net.poll, time));
        }
        if let Err(e) = net.poll.poll(&mut events, wait) {
            assert_eq!(e.kind(), io::ErrorKind::Interrupted, "waiting for sockets failed: {e}");
        }
        if !events.is_empty() {
            naps.work(shared.clock.elapsed());
        }
        mail.state.store(AWAKE, SeqCst);
        net.front.now = shared.now();
        for e in &events {
            match e.token() {
                WAKE => {}
                t @ (LISTEN | SECURE) => {
                    let secure = t == SECURE;
                    while let Ok((stream, _)) = listeners[secure as usize].as_ref().unwrap().accept() {
                        next = (next + 1) % shared.mail.len();
                        if next == me as usize {
                            net.add(stream, secure)
                        } else {
                            shared.mail[next].post(|p| p.streams.push((stream, secure)))
                        }
                    }
                }
                Token(i) => {
                    if let Some(c) = net.connections.get_mut(i).and_then(|c| c.as_mut()) {
                        let ended = e.is_read_closed() || e.is_error();
                        c.readable |= e.is_readable() || ended;
                        if ended {
                            // Known at once, also if there is much to read until the end of what it sent.
                            c.talk.hang_up(&mut net.front);
                        }
                        c.writable |= e.is_writable();
                        net.queue(i);
                    }
                }
            }
        }
        if let Some(post) = post {
            post.streams.into_iter().for_each(|(s, secure)| net.add(s, secure));
            for (h, time) in post.helped {
                net.count(h.to(), time);
                match h {
                    Helped::Answer(r) => net.place(r),
                    Helped::Begun(to, state, events) => net.begun(to, *state, events),
                    Helped::Loaded(to, bytes) => net.loaded(to, bytes),
                    Helped::Checked(r, name) => net.checked(r, name),
                }
            }
            replies = post.replies;
        }
        replies.drain(..).for_each(|r| net.place(r));
        let round = std::mem::take(&mut net.todo);
        net.take_turns(round.iter().copied(), READ);
        shared.leave(net.front.slow.drain(..));
        // The core also runs when only time has passed, or when another thread left work.
        let time = me == 0 && shared.alarm.load(SeqCst) <= shared.now().steady;
        if time {
            shared.alarm.store(i64::MAX, SeqCst);
        }
        if time || again || !net.front.events.is_empty() || shared.has_work() {
            again = shared.run(&mut net.front.events, &mut net.hand, Some(me), &mut replies);
            replies.drain(..).for_each(|r| net.place(r));
            // An answer can lead to another question.
            again |= !net.front.events.is_empty();
            shared.leave(net.front.slow.drain(..));
        }
        // Whoever is on the list again has its turn with those that came on it since.
        let mut round = round;
        round.retain(|i| !net.is_queued(*i));
        round.append(&mut net.todo);
        net.take_turns(round.into_iter(), WRITE);
        net.settle();
    }
}

impl Shared {
    /// Whether there is something to do that does not belong to a certain thread.
    fn has_work(&self) -> bool {
        self.busy.load(SeqCst) || !self.inbox.lock().unwrap().is_empty() || self.journal.has_job()
    }
}

impl Net {
    fn add(&mut self, mut stream: TcpStream, secure: bool) {
        let _ = stream.set_nodelay(true);
        let (Ok(there), Ok(local)) = (stream.peer_addr(), stream.local_addr()) else { return };
        let keys = self.shared.keys.as_ref().filter(|_| secure);
        let tls = keys.and_then(Session::new);
        if tls.is_none() && secure {
            return;
        }
        let i = self.free.pop().unwrap_or(self.connections.len());
        if self.poll.registry().register(&mut stream, Token(i), Interest::READABLE | Interest::WRITABLE).is_err() {
            return self.free.push(i);
        }
        // An IPv4 client of a socket for both comes as `::ffff:a.b.c.d`.
        let there = there.ip().to_canonical();
        let reached_at = (local.ip().to_canonical().to_string(), local.port() as i32);
        let mut peer = Peer::new(format!("/{there}"), reached_at);
        peer.secure = secure;
        let connection = self.shared.connections.fetch_add(1, Relaxed);
        let (keys, name) = (keys.map(|k| k.tls.patience), self.shared.users.as_ref().map(|u| u.file.patience));
        for (young, patience) in self.young.iter_mut().zip([keys, name]) {
            if let Some(p) = patience {
                young.push_back((self.shared.now().steady + p.as_millis() as i64, i, connection));
            }
        }
        let host = self.shared.host(there);
        let here = Address { thread: self.me, place: i as u32, connection, host, ..Default::default() };
        let connection = Connection {
            stream,
            talk: Talk::new(here, Arc::new(peer), tls.is_some()),
            tls,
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
            waits: [false; 2],
        };
        if i == self.connections.len() {
            self.connections.push(Some(connection));
        } else {
            self.connections[i] = Some(connection);
        }
        self.shared.open.fetch_add(1, Relaxed);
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
            if let Some(t) = &mut c.tls
                && !c.deaf
                && c.out.is_empty()
            {
                let n = t.end(&mut self.scratch);
                let _ = c.stream.write(&self.scratch[..n]);
            }
            let _ = self.poll.registry().deregister(&mut c.stream);
            self.shared.load.fetch_sub(c.working, SeqCst);
            self.shared.open.fetch_sub(1, Relaxed);
            self.free.push(i);
        }
    }

    /// When the next client has taken too long to agree on keys or to sign in. Those that already have go now.
    fn limit(&mut self) -> i64 {
        let mut next = i64::MAX;
        for what in [KEYS, NAME] {
            while let Some((end, i, id)) = self.young[what].front().copied() {
                let c = self.connections[i].as_ref().filter(|c| c.talk.id() == id);
                let waits = |c: &Connection| match what {
                    KEYS => c.tls.as_ref().is_some_and(|t| !t.is_ready()),
                    _ => c.talk.is_shut(&self.front),
                };
                if c.is_some_and(waits) {
                    if self.shared.now().steady < end {
                        next = next.min(end);
                        break;
                    }
                    self.remove(i);
                }
                self.young[what].pop_front();
            }
        }
        next
    }

    /// Tells those whose sign-in failed a while ago, and then their connections end. Returns when the next one is told.
    fn turn_away(&mut self) -> i64 {
        let at = self.front.now.steady + PAUSE;
        self.late.extend(self.front.late.drain(..).map(|r| (at, r)));
        while let Some((at, r)) = self.late.pop_front() {
            if self.shared.now().steady < at {
                self.late.push_front((at, r));
                return at;
            }
            self.with(r.to, |talk, front| {
                talk.answer(r.to, r.answer, front);
                talk.know(Answer::Close);
            });
        }
        i64::MAX
    }

    /// Lets those go on that were quiet for long enough. Returns when the next one may.
    fn wake(&mut self) -> i64 {
        self.front.now = self.shared.now();
        loop {
            self.quiet
                .extend(self.front.quiet.drain(..).map(|(at, to)| Reverse((at, to.place as usize, to.connection))));
            match self.quiet.peek() {
                None => return i64::MAX,
                Some(Reverse((at, ..))) if self.front.now.steady < *at => return *at,
                Some(_) => {}
            }
            let Some(Reverse((_, i, id))) = self.quiet.pop() else { continue };
            if let Some(c) = self.connections[i].as_mut().filter(|c| c.talk.id() == id) {
                c.talk.wake(&mut self.front);
                self.queue(i);
            }
        }
    }

    /// A round ends. Those whose time is limited pay for what their steps have really taken.
    fn settle(&mut self) {
        let (bill, now) = (&mut self.bill, self.front.now.steady);
        let all = std::mem::take(&mut bill.all);
        if !bill.timed.is_empty() {
            bill.until = now + AGAIN;
        } else if bill.until < now {
            bill.worked = None;
            return;
        }
        let worked = worked();
        let begun = std::mem::replace(&mut bill.worked, worked);
        let time = worked.zip(begun).map(|(worked, begun)| (worked - begun).as_nanos() / STEP);
        let each = time.map_or(1.0, |time| time as f64 / all as f64);
        for (i, steps) in bill.timed.drain(..) {
            if let Some(c) = &mut self.connections[i] {
                c.talk.count((steps as f64 * each) as isize - (steps - WAY) as isize);
            }
        }
    }

    /// Lets connections read or write, one after the other. Usually a round has time for all of them.
    fn take_turns(&mut self, all: impl Iterator<Item = usize>, step: usize) {
        let act = if step == READ { Net::read } else { Net::write };
        let mut spent = 0;
        for i in all {
            let Some(c) = &mut self.connections[i] else { continue };
            c.queued = false;
            if spent < ROUND && self.waiting[step].is_empty() {
                spent += act(self, i);
            } else if !std::mem::replace(&mut c.waits[step], true) {
                let to = c.talk.here();
                self.waiting[step].push(to.host, to.connection, i);
            }
        }
        while spent < ROUND
            && let Some(i) = self.waiting[step].next()
        {
            if let Some(c) = &mut self.connections[i] {
                c.waits[step] = false;
            }
            let steps = 1 + act(self, i);
            // A read left over from an earlier round may answer at once. That connection
            // is no longer on this round's list for writing unless we put it there.
            if step == READ {
                self.queue(i);
            }
            self.waiting[step].charge(steps as u64);
            spent += steps;
        }
    }

    /// Reads from a connection and lets its requests begin. Returns how many steps that took.
    fn read(&mut self, i: usize) -> usize {
        let Some(c) = &mut self.connections[i] else { return 0 };
        let (mut turn, mut calls, mut later) = (0, 0, false);
        self.front.spent = 0;
        while c.can_go_on(&self.front) {
            if turn >= TURN || self.front.is_tired() {
                later = true;
                break;
            }
            c.talk.go_on(c.out.is_empty(), &mut self.front);
            if c.used < c.behind.len() {
                let behind = std::mem::take(&mut c.behind);
                c.used += c.split(&behind[c.used..], &self.shared, &mut self.front);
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
            if c.missing == 0 && self.shared.load.load(SeqCst) > self.shared.memory {
                later = true;
                break;
            }
            calls += 1;
            if c.tls.is_some() {
                turn += c.read_sealed(&mut self.scratch, &self.shared, &mut self.front);
                continue;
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
                Ok((0, _)) => c.leave(&mut self.front),
                Ok((n, full)) => {
                    turn += n;
                    c.readable = full || c.has_more();
                    if c.missing == 0 {
                        let used = c.split(&self.scratch[..n], &self.shared, &mut self.front);
                        c.behind.extend_from_slice(&self.scratch[used..n]);
                    } else {
                        c.missing -= n;
                        if c.missing == 0 {
                            c.accept(&self.shared, &mut self.front);
                        }
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => c.readable = false,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => c.leave(&mut self.front),
            }
        }
        let steps = self.front.spent + calls * CALL + turn / BYTES_PER_STEP;
        self.bill.note(i, steps, &mut c.talk);
        // The front may have answered at once.
        c.say(&self.shared, &mut self.front);
        if later {
            self.queue(i);
        } else if c.gone && !c.talk.has_next() && c.used == c.behind.len() {
            self.remove(i);
        }
        steps
    }

    /// Something happens to a request, if its connection is still there.
    fn with(&mut self, to: Address, act: impl FnOnce(&mut Talk, &mut Front)) {
        let i = to.place as usize;
        let c = self.connections.get_mut(i).and_then(|c| c.as_mut());
        if let Some(c) = c.filter(|c| c.talk.id() == to.connection) {
            act(&mut c.talk, &mut self.front);
            c.say(&self.shared, &mut self.front);
            self.queue(i);
        }
    }

    /// Puts an answer in its place in the order of the connection.
    fn place(&mut self, r: Reply) {
        self.with(r.to, |talk, front| talk.answer(r.to, r.answer, front));
    }

    /// A helper has worked for a client.
    fn count(&mut self, to: Address, time: Duration) {
        let c = self.connections.get_mut(to.place as usize).and_then(|c| c.as_mut());
        if let Some(c) = c.filter(|c| c.talk.id() == to.connection) {
            c.talk.count((time.as_nanos() / STEP) as isize);
        }
    }

    /// A helper knows whether a password is right.
    fn checked(&mut self, r: Reply, name: Option<String>) {
        match name {
            Some(name) => self.with(r.to, |talk, front| {
                talk.signed_in(name, front);
                talk.answer(r.to, r.answer, front);
            }),
            None => self.front.late.push(r),
        }
    }

    /// A helper has begun with a large request.
    fn begun(&mut self, to: Address, state: State, mut events: Vec<Event>) {
        self.with(to, |talk, front| {
            talk.begun(state);
            front.events.append(&mut events);
        });
    }

    /// Records are back from the disk.
    fn loaded(&mut self, to: Address, bytes: io::Result<Bytes>) {
        let i = to.place as usize;
        let c = self.connections.get_mut(i).and_then(|c| c.as_mut());
        let Some(c) = c.filter(|c| c.talk.id() == to.connection) else { return };
        // Words of an encrypted session may have come in front of it.
        let Some(away) = c.out.iter_mut().find(|p| matches!(p, Piece::Away(_))) else { return };
        match bytes {
            Ok(b) => *away = Piece::Records(b, 0),
            Err(e) => {
                eprintln!("Old records cannot be read: {e}");
                c.leave(&mut self.front);
                c.ending = true;
            }
        }
        self.queue(i);
    }

    /// Sends what there is to send. Returns how many steps that took.
    fn write(&mut self, i: usize) -> usize {
        let Some(c) = &mut self.connections[i] else { return 0 };
        let (mut turn, mut calls) = (0, 0);
        while c.writable && !c.out.is_empty() && !c.is_loading() && turn < WRITES {
            calls += 1;
            if let Piece::File(p) = &mut c.out[0]
                && !p.is_near(LOAD)
            {
                // Nobody else may wait for the disk here.
                let first = p.split(LOAD);
                if p.len() == 0 {
                    c.out.pop_front();
                }
                c.out.push_front(Piece::Away(first.len()));
                self.shared.leave([Slow::Load(c.talk.here(), first)].into_iter());
                break;
            }
            let result = match c.tls {
                None => send(&mut c.stream, &mut c.out, WRITES - turn),
                Some(_) => c.send_sealed(&mut self.scratch, &mut turn),
            };
            match result {
                Ok(n) => {
                    turn += n;
                    c.unsent -= n;
                    skip(&mut c.out, n);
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
        let steps = calls * CALL + turn / BYTES_PER_STEP;
        self.bill.note(i, steps, &mut c.talk);
        if c.ending && c.out.is_empty() && c.talk.working() == 0 {
            self.remove(i);
        } else if c.writable && !c.out.is_empty() && !c.is_loading() || !c.waits[READ] && c.can_go_on(&self.front) {
            self.queue(i);
        }
        steps
    }
}

/// How long this thread has used a processor so far. If others have it in between, that does not count.
#[cfg(unix)]
fn worked() -> Option<Duration> {
    let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    let result = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) };
    (result == 0).then(|| Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
}

/// Windows counts this in steps of 16 ms.
#[cfg(not(unix))]
fn worked() -> Option<Duration> {
    None
}

impl Connection {
    fn push(&mut self, p: Piece) {
        self.unsent += p.len();
        self.out.push_back(p);
    }

    /// Gets the answers ready to send that are next in the order.
    fn say(&mut self, shared: &Shared, front: &mut Front) {
        while let Some((bytes, answer)) = self.talk.next_answer(front) {
            self.working -= bytes;
            shared.load.fetch_sub(bytes, SeqCst);
            match answer {
                Answer::Close => self.ending = true,
                _ if self.deaf => {}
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
                            match s {
                                Slice::Here(b) if b.len() < COPY => own.extend_from_slice(b),
                                Slice::Here(b) => pieces.push((own.len(), Piece::Records(b.clone(), 0))),
                                Slice::There(p) => pieces.push((own.len(), Piece::File(p.clone()))),
                            }
                        }
                    }
                    own.extend_from_slice(&w.buf[at..]);
                    let (own, mut from) = (Rc::new(own), 0);
                    for (to, piece) in pieces {
                        if to > from {
                            self.push(Piece::Own(own.clone(), from, to));
                        }
                        self.push(piece);
                        from = to;
                    }
                    self.push(Piece::Own(own.clone(), from, own.len()));
                }
                words => {
                    if let Some(b) = words.bytes() {
                        let len = b.len();
                        self.push(Piece::Own(Rc::new(b), 0, len));
                    }
                }
            }
        }
    }

    /// What comes next is not back from the disk yet.
    fn is_loading(&self) -> bool {
        matches!(self.out.front(), Some(Piece::Away(_)))
    }

    /// There is no room for more until some requests are answered.
    fn is_full(&self) -> bool {
        self.talk.working() >= REQUESTS || self.working + self.unsent >= BYTES
    }

    /// Whether a request can start, or more can be read. An answer changes that, and so does a socket that takes bytes again.
    fn can_go_on(&self, front: &Front) -> bool {
        if self.talk.waits() {
            return self.talk.can_go_on(self.out.is_empty(), front);
        }
        !self.ending && !self.is_full() && (self.used < self.behind.len() || self.readable && !self.gone)
    }

    /// Whether there may be more after a read that found less than it asked for. Usually the socket is empty then, and the next bytes raise a new
    /// event. But the last event has come if it said that the client has ended, and only one more read finds the end.
    fn has_more(&self) -> bool {
        self.talk.is_gone() || cfg!(windows)
    }

    /// The client is gone. The requests that wait here are still done, and then the connection goes too.
    fn leave(&mut self, front: &mut Front) {
        (self.readable, self.gone, self.deaf) = (false, true, true);
        self.out.clear();
        self.unsent = 0;
        self.talk.hang_up(front);
    }

    /// Reads from an encrypted connection once. Returns how many bytes a plain one would have read in that time.
    fn read_sealed(&mut self, scratch: &mut [u8], shared: &Shared, front: &mut Front) -> usize {
        let mut t = self.tls.take().unwrap();
        let (have, new, mut words) = (t.begin(scratch), !t.is_ready(), Vec::new());
        let n = match self.stream.read(&mut scratch[have..]) {
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                (self.readable, self.tls) = (false, Some(t));
                return 0;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                self.tls = Some(t);
                return 0;
            }
            Err(_) => 0,
        };
        self.readable = have + n == scratch.len() || self.has_more();
        if n > 0 && t.hear(&mut scratch[..have + n], &mut words, |b| self.take(b, shared, front)) {
            if !words.is_empty() {
                let sealed = self.out.iter().take_while(|p| matches!(p, Piece::Sealed(..))).count();
                self.unsent += words.len();
                self.out.insert(sealed, Piece::Sealed(words, 0));
            }
        } else {
            // The client hears why, if the socket takes it now.
            if self.out.is_empty() && !words.is_empty() {
                let _ = self.stream.write(&words);
            }
            self.leave(front);
        }
        self.tls = Some(t);
        2 * n + if new { HANDSHAKE } else { 0 }
    }

    /// Takes what was in a record: the rest of a request, and others after it.
    fn take(&mut self, mut b: &[u8], shared: &Shared, front: &mut Front) {
        if self.missing > 0 {
            let (have, n) = (self.request.len() - self.missing, b.len().min(self.missing));
            self.request[have..have + n].copy_from_slice(&b[..n]);
            self.missing -= n;
            b = &b[n..];
            if self.missing == 0 {
                self.accept(shared, front);
            }
        }
        let used = match self.behind.is_empty() {
            _ if self.ending => return,
            true => self.split(b, shared, front),
            false => 0,
        };
        self.behind.extend_from_slice(&b[used..]);
    }

    /// Sends the next bytes of an encrypted connection. Returns how many of those that were sealed before have gone, and adds the others to `turn`.
    fn send_sealed(&mut self, scratch: &mut [u8], turn: &mut usize) -> io::Result<usize> {
        if let Some(Piece::Sealed(b, from)) = self.out.front() {
            return self.stream.write(&b[*from..]);
        }
        let sealed = self.seal(scratch);
        // Without keys nothing can be said any more.
        self.ending |= sealed.is_err();
        let (len, taken) = sealed?;
        let result = self.stream.write(&scratch[..len]);
        let n = *result.as_ref().unwrap_or(&0);
        if n < len {
            self.out.push_front(Piece::Sealed(scratch[n..len].to_vec(), 0));
        }
        self.unsent = self.unsent - taken + len - n;
        *turn += n;
        result.map(|_| 0)
    }

    /// Seals as much as there is room for. Returns how long it is, and how long it was.
    fn seal(&mut self, scratch: &mut [u8]) -> io::Result<(usize, usize)> {
        let t = self.tls.as_mut().unwrap();
        if let Piece::File(p) = &mut self.out[0] {
            // It is near, so nobody waits for the disk here.
            let first = p.split(LOAD);
            if p.len() == 0 {
                self.out.pop_front();
            }
            self.out.push_front(Piece::Records(first.read()?, 0));
        }
        let (mut len, mut taken, mut short) = (0, 0, Vec::new());
        while scratch.len() - len >= 2 * (RECORD + EXTRA)
            && let Some(b) = self.out.front().and_then(|p| p.bytes())
        {
            // A long piece is sealed where it is. Short ones share a record.
            let n = b.len().min(RECORD - short.len());
            if n == RECORD {
                len += t.seal(&b[..n], &mut scratch[len..])?;
            } else {
                short.extend_from_slice(&b[..n]);
            }
            if short.len() == RECORD {
                len += t.seal(&short, &mut scratch[len..])?;
                short.clear();
            }
            taken += n;
            self.out[0].skip(n);
            if self.out[0].len() == 0 {
                self.out.pop_front();
            }
        }
        if !short.is_empty() {
            len += t.seal(&short, &mut scratch[len..])?;
        }
        Ok((len, taken))
    }

    /// Finds the requests in what arrived, until one has to wait. Returns how many bytes that took.
    fn split(&mut self, b: &[u8], shared: &Shared, front: &mut Front) -> usize {
        let all = b.len();
        let mut b = b;
        while !b.is_empty() && !self.talk.waits() && !self.is_full() && !front.is_tired() {
            let len = match b.split_first_chunk() {
                Some((len, rest)) if self.length.is_empty() => {
                    b = rest;
                    i32::from_be_bytes(*len)
                }
                _ => {
                    let n = b.len().min(4 - self.length.len());
                    self.length.extend_from_slice(&b[..n]);
                    b = &b[n..];
                    if self.length.len() < 4 {
                        break;
                    }
                    let len = i32::from_be_bytes(self.length[..].try_into().unwrap());
                    self.length.clear();
                    len
                }
            };
            // Something else than a Kafka client, or a request beyond the limit.
            let most = if self.talk.is_shut(front) { STRANGER } else { REQUEST };
            let least = if self.talk.is_bare(front) { 0 } else { 8 };
            if len < least || len as usize > most {
                self.stop(front);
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
                self.accept(shared, front);
            }
            if self.ending {
                return all;
            }
        }
        all - b.len()
    }

    /// A request is complete.
    fn accept(&mut self, shared: &Shared, front: &mut Front) {
        let frame = Arc::new(std::mem::replace(&mut self.request, Buf::new(0)));
        let bytes = frame.len();
        match self.talk.hear(frame, self.out.is_empty(), front) {
            Ok(()) => {
                self.working += bytes;
                shared.load.fetch_add(bytes, SeqCst);
            }
            Err(Refused::Malformed) => self.stop(front),
            Err(why) => self.talk.know(front.refused(why)),
        }
    }

    /// Nobody can tell what the client means. What it asked for before is answered, and that is all.
    fn stop(&mut self, front: &mut Front) {
        self.ending = true;
        self.talk.hang_up(front);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn what_is_too_much_for_one_turn_goes_with_the_next_ones() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let near = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        near.set_nonblocking(true).unwrap();
        let (mut near, mut far) = (TcpStream::from_std(near), listener.accept().unwrap().0);
        let all = Rc::new((0..260_000).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        // Short pieces and long ones, and at last a single one.
        let ends = [0, 7, 30_000, 30_000, 30_009, 150_000, 260_000];
        let mut out: VecDeque<_> = ends.windows(2).map(|w| Piece::Own(all.clone(), w[0], w[1])).collect();
        let (mut sent, mut calls) = (0, 0);
        while !out.is_empty() {
            let n = send(&mut near, &mut out, 40_000).unwrap();
            assert!(n <= 40_000, "{n} bytes in one turn");
            let mut came = vec![0; n];
            far.read_exact(&mut came).unwrap();
            assert!(came == all[sent..sent + n], "other bytes after {sent}");
            skip(&mut out, n);
            (sent, calls) = (sent + n, calls + 1);
        }
        assert!(sent == all.len() && calls >= 5, "{sent} bytes in {calls} turns");
    }
}
