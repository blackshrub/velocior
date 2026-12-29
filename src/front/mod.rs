//! The front: everything about a request that the core does not have to decide.
//!
//! Every network thread has one. It finds the partitions that a request means, answers at once what everybody may know, and asks the core for
//! the rest. When all that the core has to say is there, it writes the answer.
//!
//! Whoever shares the thread waits for all of this. So a large request goes to a helper, unread, and a long answer is written by one. Helpers
//! have a front of their own.
mod about;
mod allowance;
mod groups;
mod records;
pub mod scram;
mod sign_in;
pub mod talk;
mod transactions;
pub mod users;

use crate::{
    archive::Archive,
    buf::Bytes,
    core::{
        Address, Answer, Ask, Call, Event, Found, Now, Peer, Reply, Settings, Stored,
        access::Rules,
        directory::{Directory, Lately},
        look::Seen,
        pass::{Pass, Roles},
        quota::Limits,
    },
    hash::Map,
    protocol::{
        error::Error,
        messages::ProduceRequest,
        pieces::join,
        request::{Body, Frame, Refused, Request, respond},
        wire::Message,
    },
    slice::Part,
};
use std::{
    hash::Hash,
    io,
    sync::{Arc, Mutex},
};

/// An answer that is more work than this many pieces is written by a helper.
const HEAVY: usize = 4;

pub struct Front {
    /// The thread that has it sets this from time to time.
    pub now: Now,
    settings: Arc<Settings>,
    directory: Arc<Directory>,
    topics: Lately,
    /// Who may do what, as it was at the last request.
    rules: Arc<Rules>,
    /// How much clients may use, as it was at the last request.
    limits: Arc<Limits>,
    /// How much work the core gets at once, in steps of about a quarter of a microsecond.
    piece: usize,
    /// The work done since the thread that has it set this to zero, and after how much somebody else has a turn.
    pub spent: usize,
    share: usize,
    /// What the core has to do.
    pub events: Vec<Event>,
    /// What a helper has to do.
    pub slow: Vec<Slow>,
    /// Those who may sign in now. Without them nobody has to.
    pub users: Option<Arc<Mutex<Arc<users::Users>>>>,
    pub roles: Arc<Roles>,
    /// The answers to sign-ins that failed. They wait a while, and with them the connections end.
    pub late: Vec<Reply>,
    /// Clients that have used more than they may, and until when nothing more is read from them.
    pub quiet: Vec<(i64, Address)>,
}

/// Work that would keep others waiting.
pub enum Slow {
    /// This answer needs old records.
    Read(Reply),
    /// This answer is long.
    Write(Reply),
    /// This request is large. Nobody has looked into it yet.
    Request(Address, Arc<Peer>, Frame),
    /// A client was so slow to take these records that the system does not have them in its memory any more.
    Load(Address, Part),
    /// A client has sent its password as it is. This finds out what the client hears, and the name of the user if the password is right.
    Check(Address, Box<dyn FnOnce() -> (Answer, Option<String>) + Send>),
}

impl Slow {
    pub fn to(&self) -> Address {
        match self {
            Slow::Read(r) | Slow::Write(r) => r.to,
            Slow::Request(to, ..) | Slow::Load(to, _) | Slow::Check(to, _) => *to,
        }
    }
}

/// What a helper has done. The thread that owns the connection takes it from there.
pub enum Helped {
    Answer(Reply),
    /// A request has begun, and the core has to do this for it.
    Begun(Address, Box<State>, Vec<Event>),
    Loaded(Address, io::Result<Bytes>),
    /// With the name of the user if the password was right.
    Checked(Reply, Option<String>),
}

impl Helped {
    pub fn to(&self) -> Address {
        match self {
            Helped::Answer(r) | Helped::Checked(r, _) => r.to,
            Helped::Begun(to, ..) | Helped::Loaded(to, _) => *to,
        }
    }
}

/// How far the answer to a request is.
pub enum State {
    Ready(Answer),
    /// A helper reads it. Nothing that came after it may start before.
    Away,
    /// It comes in one piece.
    Whole,
    Pieces(Pieces),
    /// Those batches that have a place in the list of results are with the core, or it has answered.
    Produce(Parts<Stored>),
    List(Parts<Found>),
    Groups(Box<groups::Groups>),
    Cut(Parts<i64>),
    /// The core tells what there is, bit by bit.
    Names(Box<transactions::Names>),
    Writers(Box<transactions::Writers>),
    Transactions(Box<transactions::Described>),
    /// It can be given when so many more topics exist.
    Topics(Arc<Peer>, Request, usize),
}

/// What one client may do, for as long as somebody works on its request.
pub struct Permit {
    peer: Arc<Peer>,
    rules: Option<Arc<Rules>>,
    open: bool,
}

impl Permit {
    fn pass(&self) -> Pass<'_> {
        Pass::new(&self.peer, self.rules.as_deref(), self.open)
    }
}

/// A request that names many things, and what the core said about each of them.
pub struct Parts<T> {
    request: Request,
    results: Vec<Result<T, Error>>,
    /// The broker limit at the start of the produce request, also for its later pieces.
    message_limit: u32,
    /// For so many of them there is no result yet.
    left: usize,
    /// Records that a compacted topic did not take because they have no key: the number of the result, and their places in the batch.
    bare: Vec<(u32, Vec<i32>)>,
}

impl State {
    /// Whether there is still something to begin. Until then, nothing that came after it may start.
    fn is_beginning(&self) -> bool {
        match self {
            State::Away => true,
            State::Produce(p) => p.request.untaken() > 0,
            _ => false,
        }
    }
}

impl<T> Parts<T> {
    fn put(&mut self, place: u32, result: Result<T, Error>) {
        self.results[place as usize] = result;
        self.left -= 1;
    }
}

/// The answers to the pieces of a large request, until all are there.
pub struct Pieces {
    key: i16,
    version: i16,
    left: usize,
    /// How far each goes on with the one before, and the answer.
    parts: Vec<(u8, Vec<u8>)>,
    /// The connection has to end.
    close: bool,
}

impl Front {
    pub fn new(settings: Arc<Settings>, directory: Arc<Directory>, piece: usize) -> Front {
        let topics = Lately::new(directory.clone(), settings.hashes());
        let (events, slow, users, roles, late, quiet) = Default::default();
        Front {
            now: Now::default(),
            settings,
            directory,
            topics,
            rules: Default::default(),
            limits: Default::default(),
            piece,
            spent: 0,
            share: piece,
            events,
            slow,
            users,
            roles,
            late,
            quiet,
        }
    }

    /// For a helper. It only looks through the records of a large request. The core gets them bit by bit, from the thread that has the
    /// connection.
    pub fn of_helper(self) -> Front {
        Front { share: 0, ..self }
    }

    /// Does what takes a while.
    pub fn help(&mut self, work: Slow, archive: &Archive) -> io::Result<Helped> {
        Ok(match work {
            Slow::Read(r) | Slow::Write(r) => Helped::Answer(Reply { to: r.to, answer: r.answer.outside(archive)? }),
            Slow::Request(to, peer, frame) => {
                let state = match Request::read(frame) {
                    Ok(mut request) => {
                        let copies = self.settings.follower.is_some();
                        request.check_long(|name, id| {
                            !copies && self.topics.find(name, id).is_ok_and(|t| t.limits.compact)
                        });
                        self.begin(to, &peer, request)
                    }
                    Err(refused) => State::Ready(self.refused(refused)),
                };
                Helped::Begun(to, Box::new(state), std::mem::take(&mut self.events))
            }
            Slow::Load(to, part) => Helped::Loaded(to, part.read()),
            Slow::Check(to, check) => {
                let (answer, name) = check();
                Helped::Checked(Reply { to, answer }, name)
            }
        })
    }

    /// Whether others would wait for too long until this request is read and begun.
    fn is_large(&self, frame: &Frame) -> bool {
        // Of records only the lengths are read at first. Everything else is names, and each one has to be looked up.
        let bytes_per_step = if frame[..2] == ProduceRequest::KEY.to_be_bytes() { 1024 } else { 64 };
        frame.len() > self.piece * bytes_per_step
    }

    /// It has done enough for now.
    pub fn is_tired(&self) -> bool {
        self.spent >= self.share
    }

    /// Whether more of this request can begin.
    fn has_room(&self, state: &State) -> bool {
        matches!(state, State::Produce(p) if p.left - p.request.untaken() < self.piece)
    }

    /// Writes an answer now, or leaves that to a helper.
    fn write(&mut self, to: Address, heavy: bool, write: impl FnOnce() -> Answer + Send + 'static) -> State {
        if !heavy {
            return State::Ready(write());
        }
        self.slow.push(Slow::Write(Reply { to, answer: Answer::Outside(Box::new(|_| Ok(write()))) }));
        State::Whole
    }

    /// Whatever is named twice is answered once.
    fn once<T: Hash + Eq + Copy>(settings: &Settings, all: impl Iterator<Item = T>) -> Vec<T> {
        let mut seen = Map::with_hasher(settings.hashes());
        all.filter(|x| seen.insert(*x, ()).is_none()).collect()
    }

    fn permit(&self, peer: &Arc<Peer>) -> Permit {
        let rules = self.settings.guarded().then(|| self.rules.clone());
        Permit { peer: peer.clone(), rules, open: self.settings.open }
    }

    /// Starts to work on a request.
    pub fn begin(&mut self, from: Address, peer: &Arc<Peer>, request: Request) -> State {
        if peer.is_gone() && request.is_only_for_sender() {
            return State::Ready(Answer::Nothing);
        }
        if self.settings.guarded() {
            self.directory.renew(&mut self.rules);
        }
        let steps = request.work();
        self.spent += 4 + if request.key == ProduceRequest::KEY { steps / 4 } else { steps };
        match request.body() {
            Body::Produce(_) if self.has_long_keys(peer, &request) => {
                self.slow.push(Slow::Request(from, peer.clone(), request.frame().clone()));
                State::Away
            }
            Body::Produce(_) => {
                let left = request.untaken();
                let mut state = State::Produce(Parts {
                    request,
                    results: Vec::with_capacity(left),
                    left,
                    bare: Vec::new(),
                    message_limit: self.directory.message_limit(),
                });
                self.produce(from, peer, &mut state);
                state
            }
            Body::ListGroups(_) => self.list_groups(from, peer, request),
            Body::ListOffsets(_) => self.list_offsets(from, peer, request),
            Body::DeleteRecords(_) => self.delete_records(from, peer, request),
            Body::ListTransactions(_) => self.list_transactions(from, peer, request),
            Body::DescribeTransactions(_) => self.describe_transactions(from, peer, request),
            Body::DescribeProducers(_) => self.describe_producers(from, peer, request),
            Body::Metadata(_) => self.metadata(from, peer, request, true),
            Body::FindCoordinator(_) => self.coordinator(from, peer, request),
            Body::ApiVersions(_)
            | Body::DescribeCluster(_)
            | Body::DescribeQuorum(_)
            | Body::DescribeUserScramCredentials(_)
            | Body::ListConfigResources(_)
            | Body::DescribeConfigs(_) => self.about(from, peer, request),
            // Nobody has to sign in, or this client has done it.
            Body::SaslHandshake(_) | Body::SaslAuthenticate(_) => {
                State::Ready(sign_in::answer(&request, Err(Error::IllegalSaslState), Vec::new()))
            }
            _ => self.call(from, peer, request),
        }
    }

    /// The core has answered something.
    pub fn go_on(&mut self, state: &mut State, to: Address, answer: Answer) {
        let next = match (&mut *state, answer) {
            (State::Produce(p), Answer::Stored(result)) => {
                p.put(to.piece, result);
                return self.produced(to, state);
            }
            (State::List(p), Answer::Found(found)) => {
                found.into_iter().for_each(|(place, result)| p.put(place, result));
                if p.left > 0 {
                    return;
                }
                let State::List(p) = std::mem::replace(state, State::Whole) else { return };
                self.found(to, p)
            }
            (State::Cut(p), Answer::Cut(starts)) => {
                starts.into_iter().for_each(|(place, result)| p.put(place, result));
                if p.left > 0 {
                    return;
                }
                let State::Cut(p) = std::mem::replace(state, State::Whole) else { return };
                self.write(to, p.results.len() > HEAVY * self.piece, move || p.cut())
            }
            (State::Groups(_), Answer::Listed(list, more)) => {
                let State::Groups(groups) = std::mem::replace(state, State::Whole) else { return };
                self.listed(to, groups, list, more)
            }
            (State::Names(_), Answer::Seen(Seen::Names(list, now))) => {
                let State::Names(all) = std::mem::replace(state, State::Whole) else { return };
                self.named(to, all, list, now)
            }
            (State::Transactions(_), Answer::Seen(Seen::Transactions(list, rest))) => {
                let State::Transactions(all) = std::mem::replace(state, State::Whole) else { return };
                self.described(to, all, list, rest)
            }
            (State::Writers(_), Answer::Seen(Seen::Writers(list, left))) => {
                let State::Writers(all) = std::mem::replace(state, State::Whole) else { return };
                self.wrote(to, all, list, left)
            }
            (State::Topics(_, _, left), Answer::Made(count)) => {
                *left -= count;
                if *left > 0 {
                    return;
                }
                let State::Topics(peer, request, _) = std::mem::replace(state, State::Whole) else { return };
                match request.body() {
                    Body::FindCoordinator(_) => self.about(to, &peer, request),
                    _ => self.metadata(to, &peer, request, false),
                }
            }
            (State::Pieces(p), answer) => {
                p.left -= 1;
                match answer.bytes() {
                    Some(b) => p.parts[to.piece as usize].1 = b,
                    None => p.close = true,
                }
                if p.left > 0 {
                    return;
                }
                let State::Pieces(p) = std::mem::replace(state, State::Whole) else { return };
                let heavy = p.parts.len() > HEAVY;
                let all = move || Answer::Bytes(join(p.key, p.version, &p.parts));
                if p.close { State::Ready(Answer::Close) } else { self.write(to, heavy, all) }
            }
            (_, answer @ Answer::Outside(_)) => self.again(to, answer),
            (_, answer) => State::Ready(answer),
        };
        *state = next;
    }

    /// The core does all of it. What would keep it for long comes in pieces.
    fn call(&mut self, from: Address, peer: &Arc<Peer>, request: Request) -> State {
        let (key, version) = (request.key, request.version);
        let pieces = request.pieces(self.piece);
        let state = match pieces.len() {
            1 => State::Whole,
            left => {
                let parts = pieces.iter().map(|p| (p.goes_on, Vec::new())).collect();
                State::Pieces(Pieces { key, version, left, parts, close: false })
            }
        };
        for (piece, request) in (0..).zip(pieces) {
            let from = Address { piece, ..from };
            self.events.push(Event::Ask(from, Ask::Call(Box::new(Call { from, peer: peer.clone(), request }))));
        }
        state
    }

    /// The answer to a request that cannot be read.
    pub fn refused(&self, why: Refused) -> Answer {
        match why {
            Refused::Versions { correlation } => {
                let versions = about::versions(&self.directory, &self.settings, Error::UnsupportedVersion.code());
                Answer::Bytes(respond(&versions, 0, correlation).buf)
            }
            Refused::Malformed => Answer::Close,
        }
    }
}
