//! What is said on one connection, without the socket: which request can start, and which answer is the next one to send.
use super::{Front, Slow, State, sign_in, sign_in::SignIn};
use crate::{
    core::{Address, Answer, Event, Peer, Reply},
    protocol::request::{Body, Frame, Refused, Request, overlaps},
};
use std::{collections::VecDeque, sync::Arc};

pub struct Talk {
    /// Where answers go.
    here: Address,
    peer: Arc<Peer>,
    /// Requests get numbers. Answers wait here until everything before them is sent.
    asked: u64,
    answers: VecDeque<Waiting>,
    /// The kind of those that are being worked on.
    kind: i16,
    /// A request that has to wait for those before it.
    next: Option<Next>,
    sign_in: SignIn,
}

/// Nearly all of them are small ones, and a connection has only one of these, so a box would only cost time.
#[allow(clippy::large_enum_variant)]
enum Next {
    Request(Request),
    /// A large one, for a helper to read.
    Large(Frame),
}

struct Waiting {
    /// The size of the request.
    bytes: usize,
    state: State,
}

impl Talk {
    pub fn new(here: Address, peer: Arc<Peer>) -> Talk {
        Talk { here, peer, asked: 0, answers: VecDeque::new(), kind: -1, next: None, sign_in: SignIn::New }
    }

    pub fn id(&self) -> u64 {
        self.here.connection
    }

    pub fn here(&self) -> Address {
        self.here
    }

    /// Requests that were started, and whose answers are not all here.
    pub fn working(&self) -> usize {
        self.answers.len()
    }

    /// The last request has not begun, or not with all of it. Nobody may ask for more until then.
    pub fn waits(&self) -> bool {
        self.next.is_some() || self.beginning().is_some()
    }

    fn beginning(&self) -> Option<&State> {
        self.answers.back().map(|w| &w.state).filter(|s| s.is_beginning())
    }

    /// The client has to sign in before it can ask for anything else.
    pub fn is_shut(&self, front: &Front) -> bool {
        front.users.is_some() && self.peer.user.get().is_none()
    }

    /// Whether the last request can begin or go on. `quiet` says that all answers until now are sent.
    ///
    /// Those of one kind may overlap if their answers are short. So a producer sends the next batch before it has heard about the last one. All
    /// others come one after the other. Whoever sends records and then asks for the newest offset gets the right one, and a connection has only
    /// one large answer at a time.
    pub fn can_go_on(&self, quiet: bool, front: &Front) -> bool {
        let Some(next) = &self.next else { return self.beginning().is_some_and(|s| front.has_room(s)) };
        let key = match next {
            Next::Request(r) => r.key,
            Next::Large(frame) => i16::from_be_bytes([frame[0], frame[1]]),
        };
        if self.answers.is_empty() { quiet || overlaps(key) } else { overlaps(key) && key == self.kind }
    }

    /// A request has arrived.
    pub fn hear(&mut self, frame: Frame, quiet: bool, front: &mut Front) -> Result<(), Refused> {
        debug_assert!(!self.waits());
        // A helper cannot take part in a sign-in.
        let large = !self.is_shut(front) && front.is_large(&frame);
        self.next = Some(if large { Next::Large(frame) } else { Next::Request(Request::read(frame)?) });
        self.go_on(quiet, front);
        Ok(())
    }

    /// Goes on with the last request, if it can.
    pub fn go_on(&mut self, quiet: bool, front: &mut Front) {
        if !self.can_go_on(quiet, front) {
            return;
        }
        let Some(next) = self.next.take() else {
            let to = Address { order: self.asked - 1, ..self.here };
            return front.produce(to, &mut self.answers.back_mut().unwrap().state);
        };
        let to = Address { order: self.asked, ..self.here };
        let (kind, bytes, state) = match next {
            Next::Request(r) => (r.key, r.len(), self.begin(to, r, front)),
            Next::Large(frame) => {
                let (kind, bytes) = (i16::from_be_bytes([frame[0], frame[1]]), frame.len());
                front.slow.push(Slow::Request(to, self.peer.clone(), frame));
                (kind, bytes, State::Away)
            }
        };
        self.kind = kind;
        self.answers.push_back(Waiting { bytes, state });
        self.asked += 1;
    }

    /// Everything that is not large begins here. Before the sign-in only what belongs to it is answered, and anything else ends the connection.
    fn begin(&mut self, to: Address, r: Request, front: &mut Front) -> State {
        let users = match &front.users {
            Some(users) if self.peer.user.get().is_none() => users,
            _ => return front.begin(to, &self.peer, r),
        };
        match r.body() {
            Body::ApiVersions(_) => front.begin(to, &self.peer, r),
            Body::SaslHandshake(h) => {
                let result = self.sign_in.choose(r.version, h.mechanism);
                State::Ready(sign_in::answer(&r, result.map(|()| "")))
            }
            Body::SaslAuthenticate(a) => match self.sign_in.go_on(a.auth_bytes, users) {
                Ok((text, name)) => {
                    if let Some(name) = name {
                        let _ = self.peer.user.set(name);
                    }
                    State::Ready(sign_in::answer(&r, Ok(&text)))
                }
                Err(e) => {
                    // Until its answer is there, nothing that came after it can start.
                    front.late.push(Reply { to, answer: sign_in::answer(&r, Err(e)) });
                    State::Away
                }
            },
            _ => State::Ready(Answer::Close),
        }
    }

    /// A helper has begun with the last request.
    pub fn begun(&mut self, state: State) {
        self.answers.back_mut().unwrap().state = state;
    }

    /// Something was asked that can be answered at once.
    pub fn know(&mut self, answer: Answer) {
        self.answers.push_back(Waiting { bytes: 0, state: State::Ready(answer) });
        self.asked += 1;
    }

    /// There is an answer to a request, or a part of one.
    pub fn answer(&mut self, to: Address, answer: Answer, front: &mut Front) {
        let first = self.asked - self.answers.len() as u64;
        front.go_on(&mut self.answers[(to.order - first) as usize].state, to, answer);
    }

    /// The next answer to send, and the size of its request.
    pub fn next_answer(&mut self) -> Option<(usize, Answer)> {
        let w = self.answers.pop_front_if(|w| matches!(w.state, State::Ready(_)))?;
        let State::Ready(answer) = w.state else { return None };
        Some((w.bytes, answer))
    }

    /// The client is gone. What it asked for is still done if it changes anything for others.
    pub fn hang_up(&mut self, front: &mut Front) {
        if self.peer.is_gone() {
            return;
        }
        self.peer.hang_up(front.now);
        if !self.answers.is_empty() {
            front.events.push(Event::Gone(self.id()));
        }
    }
}
