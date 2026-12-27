//! The sign-in of a connection: what a client hears when it says how it wants to sign in, who it is, and that it has the password.
use super::{
    scram::{Asked, First, Mechanism, nonce},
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

/// How far it is.
#[derive(Default)]
pub enum SignIn {
    #[default]
    New,
    /// The client has said how it wants to sign in.
    Chosen(Mechanism),
    /// It has said who it is. Now it has to show that it knows the password.
    Asked(Box<Asked>),
}

impl SignIn {
    /// The client says how. If the server does not have that, it can choose again.
    pub fn choose(&mut self, version: i16, name: &str) -> Result<(), Error> {
        *self = SignIn::New;
        // After version 0 the messages would come without a header, and nobody here reads those.
        if version == 0 {
            return Err(Error::UnsupportedVersion);
        }
        *self = SignIn::Chosen(Mechanism::named(name).ok_or(Error::UnsupportedSaslMechanism)?);
        Ok(())
    }

    /// Takes the next message of the client. Returns the answer, and with the last one the name of the user.
    pub fn go_on(&mut self, message: &[u8], users: &Users) -> Result<(String, Option<String>), Error> {
        let failed = |_| Error::SaslAuthenticationFailed;
        match std::mem::take(self) {
            SignIn::New => Err(Error::IllegalSaslState),
            SignIn::Chosen(mechanism) => {
                let first = First::read(message).map_err(failed)?;
                let user = users.look_up(mechanism, &first.name);
                let (asked, answer) = first.answer(user, &nonce());
                *self = SignIn::Asked(Box::new(asked));
                Ok((answer, None))
            }
            SignIn::Asked(asked) => {
                let welcome = asked.finish(message).map_err(failed)?;
                Ok((welcome.message, Some(welcome.name)))
            }
        }
    }
}

/// The answer to one of the two requests that belong to a sign-in.
pub fn answer(r: &Request, result: Result<&str, Error>) -> Answer {
    let error_code = result.map_or_else(|e| e.code(), |_| 0);
    let written = match r.body() {
        Body::SaslHandshake(_) => {
            // Where nobody can sign in, there is nothing to choose from.
            let none = error_code == Error::IllegalSaslState.code();
            let mechanisms = if none { Vec::new() } else { Mechanism::ALL.map(Mechanism::name).to_vec() };
            respond(&SaslHandshakeResponse { error_code, mechanisms }, r.version, r.correlation)
        }
        _ => {
            let (auth_bytes, error_message) = (result.unwrap_or("").as_bytes(), result.err().and_then(|e| e.message()));
            let answer = SaslAuthenticateResponse { error_code, error_message, auth_bytes, session_lifetime_ms: 0 };
            respond(&answer, r.version, r.correlation)
        }
    };
    Answer::Bytes(written.buf)
}
