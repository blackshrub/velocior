//! What is said on one connection, without the socket: which request can start, and which answer is the next one to send.
use crate::{
    core::{Address, Answer, Call, Event, Peer},
    protocol::{pieces::join, request::Request},
};
use std::{collections::VecDeque, sync::Arc};

pub struct Talk {
    thread: u32,
    id: u64,
    peer: Arc<Peer>,
    /// The size of a piece.
    piece: usize,
    /// Requests get numbers. Answers wait here until everything before them is sent.
    asked: u64,
    answers: VecDeque<Waiting>,
    /// The kind of those that are being worked on.
    kind: i16,
    /// A request that has to wait for those before it.
    next: Option<Request>,
}

struct Waiting {
    /// The size of the request.
    bytes: usize,
    answer: Option<Answer>,
    joiner: Option<Box<Joiner>>,
}

/// The answers to the pieces of a large request, until all are there.
struct Joiner {
    key: i16,
    version: i16,
    left: usize,
    /// How far each goes on with the one before, and the answer.
    parts: Vec<(u8, Vec<u8>)>,
    other: Option<Answer>,
}

impl Joiner {
    fn put(&mut self, piece: u32, answer: Answer) -> Option<Answer> {
        match answer {
            // What a piece says without words counts for the whole: that there is no answer, or that the connection ends.
            Answer::Nothing if self.other.is_some() => {}
            Answer::Nothing | Answer::Close => self.other = Some(answer),
            words => self.parts[piece as usize].1 = words.bytes().unwrap(),
        }
        self.left -= 1;
        let whole = || Answer::Bytes(join(self.key, self.version, &self.parts));
        (self.left == 0).then(|| self.other.take().unwrap_or_else(whole))
    }
}

impl Talk {
    /// No other connection has the same number.
    pub fn new(thread: u32, id: u64, peer: Arc<Peer>, piece: usize) -> Talk {
        Talk { thread, id, peer, piece, asked: 0, answers: VecDeque::new(), kind: -1, next: None }
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    /// Requests that were started, and whose answers are not all here.
    pub fn working(&self) -> usize {
        self.answers.len()
    }

    /// A request waits, and nobody may ask for more until it has started.
    pub fn waits(&self) -> bool {
        self.next.is_some()
    }

    /// Whether the request that waits can start. `quiet` says that all answers until now are sent.
    ///
    /// Those of one kind may overlap if their answers are short. So a producer sends the next batch before it has heard about the last one. All
    /// others come one after the other. Whoever sends records and then asks for the newest offset gets the right one, and a connection has only
    /// one large answer at a time.
    pub fn can_start(&self, quiet: bool) -> bool {
        self.next.as_ref().is_some_and(|r| match self.answers.is_empty() {
            true => quiet || r.overlaps(),
            false => r.overlaps() && r.key == self.kind,
        })
    }

    /// A request has arrived.
    pub fn ask(&mut self, request: Request, quiet: bool, events: &mut Vec<Event>) {
        debug_assert!(self.next.is_none());
        self.next = Some(request);
        self.go_on(quiet, events);
    }

    /// Starts the request that waits, if it can.
    pub fn go_on(&mut self, quiet: bool, events: &mut Vec<Event>) {
        if !self.can_start(quiet) {
            return;
        }
        let request = self.next.take().unwrap();
        let (key, version, bytes) = (request.key, request.version, request.len());
        self.kind = key;
        let pieces = request.pieces(self.piece);
        let joiner = (pieces.len() > 1).then(|| {
            let parts = pieces.iter().map(|p| (p.goes_on, Vec::new())).collect();
            Box::new(Joiner { key, version, left: pieces.len(), parts, other: None })
        });
        self.answers.push_back(Waiting { bytes, answer: None, joiner });
        for (piece, request) in (0..).zip(pieces) {
            let from = Address { thread: self.thread, piece, connection: self.id, order: self.asked };
            events.push(Event::Call(Call { from, peer: self.peer.clone(), request }));
        }
        self.asked += 1;
    }

    /// Something was asked that can be answered at once.
    pub fn know(&mut self, answer: Answer) {
        self.answers.push_back(Waiting { bytes: 0, answer: Some(answer), joiner: None });
        self.asked += 1;
    }

    /// The core has answered a request, or a piece of one.
    pub fn answer(&mut self, to: Address, answer: Answer) {
        let first = self.asked - self.answers.len() as u64;
        let w = &mut self.answers[(to.order - first) as usize];
        w.answer = match &mut w.joiner {
            None => Some(answer),
            Some(j) => j.put(to.piece, answer),
        };
    }

    /// The next answer to send, and the size of its request.
    pub fn next_answer(&mut self) -> Option<(usize, Answer)> {
        let w = self.answers.pop_front_if(|w| w.answer.is_some())?;
        Some((w.bytes, w.answer.unwrap()))
    }

    /// The client is gone. What it asked for is still done, because it may have changed something.
    pub fn hang_up(&mut self, events: &mut Vec<Event>) {
        self.peer.is_gone();
        if !self.answers.is_empty() {
            events.push(Event::Gone(self.id));
        }
    }
}
