//! The sign-in of a connection: what a client hears when it says how it wants to sign in, who it is, and that it has the password.
use super::{
    scram::{Asked, First, Mechanism, Welcome, nonce},
    users::Users,
};
use crate::{
    core::Answer,
    protocol::{
        error::Error,
        messages::{SaslAuthenticateResponse, SaslHandshakeResponse},
        request::{Body, Request, respond},
    },
};

/// With this one the client sends the password itself (RFC 4616).
const PLAIN: &str = "PLAIN";

pub struct SignIn {
    /// Nobody can read along. Only then may a password be sent as it is.
    encrypted: bool,
    /// The client chose with version 0. Its messages come without a header from then on, and the answers go back the same way.
    bare: bool,
    step: Step,
}

/// How far it is.
enum Step {
    New,
    /// The client has said how it wants to sign in: it shows that it knows the password,
    Scram(Mechanism),
    /// or it sends it.
    Plain,
    /// It has said who it is. Now it has to show that it knows the password.
    Asked(Box<Asked>),
}

/// What comes of a message.
pub enum Outcome {
    /// The server says this, and it is the client's turn again.
    More(String),
    Welcome(Welcome),
    /// This takes milliseconds, so it is work for a helper.
    Check(Password),
}

/// A password that was sent as it is, and the user it should belong to.
pub struct Password {
    name: String,
    password: String,
}

impl SignIn {
    pub fn new(encrypted: bool) -> SignIn {
        SignIn { encrypted, bare: false, step: Step::New }
    }

    /// What the client can choose from.
    pub fn offer(&self) -> Vec<&'static str> {
        Mechanism::ALL.map(Mechanism::name).into_iter().chain(self.encrypted.then_some(PLAIN)).collect()
    }

    /// The client says how. If the server does not have that, it can choose again.
    pub fn choose(&mut self, version: i16, name: &str) -> Result<(), Error> {
        *self = SignIn::new(self.encrypted);
        self.step = match Mechanism::named(name) {
            Some(mechanism) => Step::Scram(mechanism),
            None if name == PLAIN && self.encrypted => Step::Plain,
            None => return Err(Error::UnsupportedSaslMechanism),
        };
        self.bare = version == 0;
        Ok(())
    }

    /// The next frame is a message of the mechanism and nothing else.
    pub fn is_bare(&self) -> bool {
        self.bare
    }

    /// Takes the next message of the client.
    pub fn go_on(&mut self, message: &[u8], users: &Users) -> Result<Outcome, Error> {
        let failed = |_| Error::SaslAuthenticationFailed;
        match std::mem::replace(&mut self.step, Step::New) {
            Step::New => Err(Error::IllegalSaslState),
            Step::Scram(mechanism) => {
                let first = First::read(message).map_err(failed)?;
                let user = users.look_up(mechanism, &first.name);
                let (asked, answer) = first.answer(user, &nonce());
                self.step = Step::Asked(Box::new(asked));
                Ok(Outcome::More(answer))
            }
            Step::Asked(asked) => asked.finish(message).map(Outcome::Welcome).map_err(failed),
            Step::Plain => Password::read(message).map(Outcome::Check).ok_or(Error::SaslAuthenticationFailed),
        }
    }
}

impl Password {
    /// The name to act for, the name of the user and the password, with a zero between them. Nobody can act for somebody else.
    fn read(message: &[u8]) -> Option<Password> {
        let parts: Vec<_> = str::from_utf8(message).ok()?.split('\0').collect();
        let [other, name, password] = parts[..] else { return None };
        let fine = !name.is_empty() && !password.is_empty() && (other.is_empty() || other == name);
        fine.then(|| Password { name: name.to_string(), password: password.to_string() })
    }

    /// The name of the user, if the password is right.
    pub fn check(self, users: &Users) -> Option<String> {
        users.fit(&self.name, self.password.as_bytes()).then_some(self.name)
    }
}

/// The answer to one of the two requests that belong to a sign-in. The first of them hears what it can choose from.
pub fn answer(r: &Request, result: Result<&str, Error>, mechanisms: Vec<&str>) -> Answer {
    let error_code = result.map_or_else(|e| e.code(), |_| 0);
    let written = match r.body() {
        Body::SaslHandshake(_) => respond(&SaslHandshakeResponse { error_code, mechanisms }, r.version, r.correlation),
        _ => {
            let (auth_bytes, error_message) = (result.unwrap_or("").as_bytes(), result.err().and_then(|e| e.message()));
            let answer = SaslAuthenticateResponse { error_code, error_message, auth_bytes, session_lifetime_ms: 0 };
            respond(&answer, r.version, r.correlation)
        }
    };
    Answer::Bytes(written.buf)
}

/// The answer to a message without a header. Whoever fails hears nothing, as with Kafka: the connection ends.
pub fn bare_answer(result: Result<&str, Error>) -> Answer {
    match result {
        Ok(text) => Answer::Bytes([&(text.len() as u32).to_be_bytes()[..], text.as_bytes()].concat()),
        Err(_) => Answer::Close,
    }
}
