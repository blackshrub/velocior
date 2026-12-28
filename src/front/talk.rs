//! What is said on one connection, without the socket: which request can start, and which answer is the next one to send.
use super::{
    Front, Slow, State,
    allowance::Allowance,
    sign_in,
    sign_in::{Outcome, SignIn},
};
use crate::{
    core::{Address, Answer, Event, Peer, Reply, pass::User, quota::What},
    protocol::{
        error::Error,
        messages::{ProduceRequest, SaslAuthenticateRequest},
        request::{Body, Frame, Refused, Request, client_of, overlaps, tell_wait},
        wire::Message,
    },
};
use std::{
    collections::VecDeque,
    sync::{Arc, atomic::Ordering::Relaxed},
};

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
    /// What the client may still use. Nobody looks for that as long as there are no limits.
    allowance: Option<Box<Allowance>>,
    /// Steps that were done for the client since its last answer.
    steps: isize,
    quiet: Option<Quiet>,
}

/// The client has used more than it may, so nothing more is read from it for a while.
#[derive(Clone, Copy)]
struct Quiet {
    until: i64,
    /// More milliseconds after that, unless the limit is a higher one by then.
    rest: u64,
    what: What,
}

/// Nearly all of them are small ones, and a connection has only one of these, so a box would only cost time.
#[allow(clippy::large_enum_variant)]
enum Next {
    Request(Request),
    /// A large one, for a helper to read.
    Large(Frame),
    /// A message of the sign-in without a header.
    Bare(Frame),
}

struct Waiting {
    /// The size of the request, its kind and its version.
    bytes: usize,
    kind: i16,
    version: i16,
    /// The client is told to wait for so many milliseconds until it asks again.
    wait: u64,
    state: State,
}

impl Talk {
    pub fn new(here: Address, peer: Arc<Peer>, encrypted: bool) -> Talk {
        let sign_in = SignIn::new(encrypted);
        Talk {
            here,
            peer,
            asked: 0,
            answers: VecDeque::new(),
            kind: -1,
            next: None,
            sign_in,
            allowance: None,
            steps: 0,
            quiet: None,
        }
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

    /// Nobody may ask for more until the last request has begun with all of it, and until enough time has passed for what the client has used.
    pub fn waits(&self) -> bool {
        self.has_next() || self.quiet.is_some()
    }

    /// The last request has not begun, or not with all of it.
    pub fn has_next(&self) -> bool {
        self.next.is_some() || self.beginning().is_some()
    }

    fn beginning(&self) -> Option<&State> {
        self.answers.back().map(|w| &w.state).filter(|s| s.is_beginning())
    }

    /// The client has to sign in before it can ask for anything else.
    pub fn is_shut(&self, front: &Front) -> bool {
        front.users.is_some() && self.peer.user.get().is_none()
    }

    /// Its next frame is a message of the sign-in without a header.
    pub fn is_bare(&self, front: &Front) -> bool {
        self.sign_in.is_bare() && self.is_shut(front)
    }

    /// The client has the right password.
    pub fn signed_in(&mut self, name: String, front: &Front) {
        let admin = front.settings.admins.contains(&name);
        self.know_user(User { name: format!("User:{name}").into(), admin, roles: front.roles.clone() });
    }

    fn know_user(&mut self, user: User) {
        let _ = self.peer.user.set(user);
        self.allowance = None;
    }

    /// Whether the last request can begin or go on. `quiet` says that all answers until now are sent.
    ///
    /// Those of one kind may overlap if their answers are short. So a producer sends the next batch before it has heard about the last one. All
    /// others come one after the other. Whoever sends records and then asks for the newest offset gets the right one, and a connection has only
    /// one large answer at a time.
    pub fn can_go_on(&self, quiet: bool, front: &Front) -> bool {
        let Some(next) = &self.next else { return self.beginning().is_some_and(|s| front.has_room(s)) };
        if self.quiet.is_some() {
            return false;
        }
        let key = match next {
            Next::Request(r) => r.key,
            Next::Large(frame) => i16::from_be_bytes([frame[0], frame[1]]),
            Next::Bare(_) => SaslAuthenticateRequest::KEY,
        };
        if self.answers.is_empty() { quiet || overlaps(key) } else { overlaps(key) && key == self.kind }
    }

    /// A request has arrived.
    pub fn hear(&mut self, frame: Frame, quiet: bool, front: &mut Front) -> Result<(), Refused> {
        debug_assert!(!self.waits());
        self.next = Some(if self.is_bare(front) {
            Next::Bare(frame)
        } else if !self.is_shut(front) && front.is_large(&frame) {
            // Not during a sign-in: a helper cannot take part in it.
            Next::Large(frame)
        } else {
            Next::Request(Request::read(frame)?)
        });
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
            return front.produce(to, &self.peer, &mut self.answers.back_mut().unwrap().state);
        };
        let to = Address { order: self.asked, ..self.here };
        let (kind, version, bytes) = match &next {
            Next::Request(r) => (r.key, r.version, r.len()),
            Next::Large(f) => (i16::from_be_bytes([f[0], f[1]]), i16::from_be_bytes([f[2], f[3]]), f.len()),
            Next::Bare(f) => (SaslAuthenticateRequest::KEY, 0, f.len()),
        };
        match &next {
            Next::Request(r) => self.allow(r.client(), front),
            Next::Large(frame) => self.allow(client_of(frame), front),
            Next::Bare(_) => {}
        }
        let wait = if kind == ProduceRequest::KEY { self.charge(What::Produce, bytes, front) } else { 0 };
        let state = match next {
            Next::Request(r) => self.begin(to, r, front),
            Next::Bare(frame) => self.take(to, &frame, sign_in::bare_answer, front),
            Next::Large(frame) => {
                front.slow.push(Slow::Request(to, self.peer.clone(), frame));
                State::Away
            }
        };
        self.kind = kind;
        self.answers.push_back(Waiting { bytes, kind, version, wait, state });
        self.asked += 1;
    }

    /// Finds out what the client may still use. Where there are no limits, this is a look at two numbers.
    fn allow(&mut self, client: &str, front: &mut Front) {
        front.directory.renew_limits(&mut front.limits);
        let found = self.allowance.as_ref().is_some_and(|a| a.is_for(client, front));
        if found || self.allowance.is_none() && front.limits.is_empty() {
            return;
        }
        // Who has not signed in may do nothing that costs much, and nobody knows yet whom that belongs to.
        let user = self.peer.account().filter(|_| !front.limits.is_empty() && !self.is_shut(front));
        self.allowance = user.map(|user| Box::new(Allowance::new(user, client, front)));
        self.peer.most.store(self.allowance.as_ref().map_or(usize::MAX, |a| a.most()), Relaxed);
        self.steps = 0;
        self.peer.steps.store(0, Relaxed);
    }

    /// Takes what a request uses from what the client may use. Returns how many milliseconds the client has to be quiet now.
    fn charge(&mut self, what: What, amount: usize, front: &mut Front) -> u64 {
        let wait = self.allowance.as_ref().map_or(0, |a| a.take(what, amount as f64, front));
        self.hush(what, wait, front)
    }

    /// Lets nothing more in for so many milliseconds. Returns how many of them the client should hear of. Nobody has to wait who is gone: only what
    /// was on its way is left to do.
    fn hush(&mut self, what: What, wait: u64, front: &mut Front) -> u64 {
        let first = wait.min(what.longest());
        let until = front.now.steady + first as i64;
        if first > 0 && !self.peer.is_gone() && self.quiet.is_none_or(|q| q.until < until) {
            // Bytes are counted to the end. For anything else the client can ask again after a while, and hears again that it has to wait.
            let rest = if matches!(what, What::Produce | What::Fetch) { wait - first } else { 0 };
            self.quiet = Some(Quiet { until, rest, what });
            front.quiet.push((until, self.here));
        }
        first
    }

    /// Time has passed, and the client may go on if it was enough.
    pub fn wake(&mut self, front: &mut Front) {
        let Some(q) = self.quiet.take_if(|q| q.until <= front.now.steady) else { return };
        // It waits for its own share of the rest: others with the same limit go on using it, and with them it could last forever.
        if q.rest > 0 {
            let client = self.allowance.as_ref().map_or(String::new(), |a| a.client().to_string());
            self.allow(&client, front);
            let wait = self.allowance.as_ref().map_or(0, |a| a.take(q.what, 0.0, front));
            self.hush(q.what, wait.min(q.rest), front);
        }
    }

    /// Whether somebody has to find out how long the work for this client takes.
    pub fn is_timed(&self) -> bool {
        self.allowance.as_ref().is_some_and(|a| a.is_timed())
    }

    /// Somebody has worked for the client.
    pub fn count(&mut self, steps: isize) {
        self.steps += steps;
    }

    /// Everything that is not large begins here. Before the sign-in only what belongs to it is answered, and anything else ends the connection.
    fn begin(&mut self, to: Address, r: Request, front: &mut Front) -> State {
        // Nobody outside of this process knows the word, so this is the part of the server that copies from another one.
        if let Body::SaslHandshake(h) = r.body()
            && front.settings.follower.as_deref() == Some(h.mechanism)
        {
            self.know_user(User { admin: true, ..Default::default() });
            return State::Ready(sign_in::answer(&r, Ok(""), Vec::new()));
        }
        if !self.is_shut(front) {
            return front.begin(to, &self.peer, r);
        }
        match r.body() {
            Body::ApiVersions(_) => front.begin(to, &self.peer, r),
            Body::SaslHandshake(h) => {
                let result = self.sign_in.choose(r.version, h.mechanism);
                State::Ready(sign_in::answer(&r, result.map(|()| ""), self.sign_in.offer()))
            }
            Body::SaslAuthenticate(a) => {
                self.take(to, a.auth_bytes, |result| sign_in::answer(&r, result, Vec::new()), front)
            }
            _ => State::Ready(Answer::Close),
        }
    }

    /// Takes a message of the sign-in. Whether it came with a header is known only to `answer`.
    fn take(
        &mut self,
        to: Address,
        message: &[u8],
        answer: impl Fn(Result<&str, Error>) -> Answer,
        front: &mut Front,
    ) -> State {
        let users = front.users.as_ref().expect("without users nobody signs in").lock().unwrap().clone();
        match self.sign_in.go_on(message, &users) {
            Ok(Outcome::More(text)) => State::Ready(answer(Ok(&text))),
            Ok(Outcome::Welcome(w)) => {
                self.signed_in(w.name, front);
                State::Ready(answer(Ok(&w.message)))
            }
            // Until there is an answer, nothing that came after it is even looked at: nobody knows yet what it means.
            Ok(Outcome::Check(password)) => {
                let (right, wrong) = (answer(Ok("")), answer(Err(Error::SaslAuthenticationFailed)));
                let check = move || password.check(&users).map_or((wrong, None), |name| (right, Some(name)));
                front.slow.push(Slow::Check(to, Box::new(check)));
                State::Away
            }
            Err(e) => {
                front.late.push(Reply { to, answer: answer(Err(e)) });
                State::Away
            }
        }
    }

    /// A helper has begun with the last request.
    pub fn begun(&mut self, state: State) {
        self.answers.back_mut().unwrap().state = state;
    }

    /// Something was asked that can be answered at once.
    pub fn know(&mut self, answer: Answer) {
        self.answers.push_back(Waiting { bytes: 0, kind: -1, version: 0, wait: 0, state: State::Ready(answer) });
        self.asked += 1;
    }

    /// There is an answer to a request, or a part of one.
    pub fn answer(&mut self, to: Address, answer: Answer, front: &mut Front) {
        let at = (to.order + self.answers.len() as u64 - self.asked) as usize;
        let (mut wait, answer) = match answer {
            Answer::Wait(wait, answer) => (self.hush(What::Changes, wait, front), *answer),
            answer => (0, answer),
        };
        front.go_on(&mut self.answers[at].state, to, answer);
        if self.allowance.is_some()
            && let State::Ready(Answer::Fetched(f)) = &self.answers[at].state
        {
            let bytes = f.slices().iter().map(|s| s.len()).sum();
            wait = self.charge(What::Fetch, bytes, front);
        }
        self.answers[at].wait = self.answers[at].wait.max(wait);
    }

    /// The next answer to send, and the size of its request.
    pub fn next_answer(&mut self, front: &mut Front) -> Option<(usize, Answer)> {
        let w = self.answers.pop_front_if(|w| matches!(w.state, State::Ready(_)))?;
        let State::Ready(mut answer) = w.state else { return None };
        let mut wait = w.wait;
        if let Some(a) = &self.allowance {
            let steps = std::mem::take(&mut self.steps) + self.peer.steps.swap(0, Relaxed) as isize;
            let owed = a.work(steps, front);
            wait = wait.max(self.hush(What::Requests, owed, front));
        }
        if wait > 0 {
            answer = match answer {
                Answer::Fetched(mut f) => {
                    f.wait = wait as i32;
                    Answer::Fetched(f)
                }
                Answer::Bytes(_) | Answer::Later(_) => {
                    let mut bytes = answer.bytes().unwrap_or_default();
                    tell_wait(&mut bytes, w.kind, w.version, wait as i32);
                    Answer::Bytes(bytes)
                }
                other => other,
            };
        }
        Some((w.bytes, answer))
    }

    pub fn is_gone(&self) -> bool {
        self.peer.is_gone()
    }

    /// The client is gone. What it asked for is still done if it changes anything for others.
    pub fn hang_up(&mut self, front: &mut Front) {
        if self.peer.is_gone() {
            return;
        }
        self.peer.hang_up(front.now);
        self.quiet = None;
        if !self.answers.is_empty() {
            front.events.push(Event::Gone(self.id()));
        }
    }
}
