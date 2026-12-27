//! Signing in with SCRAM (RFC 5802 and 7677), without the socket: what the client says goes in, what the server says comes out.
//!
//! The password never crosses the network, and the server does not have it either. It keeps a salt and two keys that are made from the
//! password. The client proves that it knows the password, and the server proves that it has the keys.
use aws_lc_rs::{constant_time::verify_slices_are_equal, digest, hmac, pbkdf2, rand};
use std::num::NonZeroU32;

/// Fewer make it too cheap to try out passwords, and the clients of Kafka refuse them as well.
pub const FEWEST_ITERATIONS: u32 = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mechanism {
    Sha256,
    Sha512,
}

impl Mechanism {
    pub const ALL: [Mechanism; 2] = [Mechanism::Sha256, Mechanism::Sha512];

    pub fn name(self) -> &'static str {
        match self {
            Mechanism::Sha256 => "SCRAM-SHA-256",
            Mechanism::Sha512 => "SCRAM-SHA-512",
        }
    }

    pub fn named(name: &str) -> Option<Mechanism> {
        Mechanism::ALL.into_iter().find(|m| m.name() == name)
    }

    /// The size of its keys.
    pub fn size(self) -> usize {
        self.hmac().digest_algorithm().output_len()
    }

    fn hmac(self) -> hmac::Algorithm {
        match self {
            Mechanism::Sha256 => hmac::HMAC_SHA256,
            Mechanism::Sha512 => hmac::HMAC_SHA512,
        }
    }

    fn sign(self, key: &[u8], text: &[u8]) -> hmac::Tag {
        hmac::sign(&hmac::Key::new(self.hmac(), key), text)
    }

    fn digest(self, bytes: &[u8]) -> digest::Digest {
        digest::digest(self.hmac().digest_algorithm(), bytes)
    }
}

/// What the server keeps of a password. It is not enough to sign in, but enough to try out passwords, so it stays secret.
#[derive(Clone)]
pub struct Keys {
    pub mechanism: Mechanism,
    pub iterations: NonZeroU32,
    pub salt: Vec<u8>,
    /// The checksum of the key that the client has to know.
    pub stored: Vec<u8>,
    /// The key that shows the client whom it talks to.
    pub server: Vec<u8>,
}

impl Keys {
    /// Takes milliseconds, and is meant to.
    pub fn new(mechanism: Mechanism, password: &[u8], salt: Vec<u8>, iterations: NonZeroU32) -> Keys {
        let kind = match mechanism {
            Mechanism::Sha256 => pbkdf2::PBKDF2_HMAC_SHA256,
            Mechanism::Sha512 => pbkdf2::PBKDF2_HMAC_SHA512,
        };
        let mut salted = vec![0; mechanism.size()];
        pbkdf2::derive(kind, iterations, &salt, password, &mut salted);
        let stored = mechanism.digest(mechanism.sign(&salted, b"Client Key").as_ref()).as_ref().to_vec();
        let server = mechanism.sign(&salted, b"Server Key").as_ref().to_vec();
        Keys { mechanism, iterations, salt, stored, server }
    }

    /// Whether they are made from this password, for a client that sends it as it is. As slow as `new`.
    pub fn fit(&self, password: &[u8]) -> bool {
        let others = Keys::new(self.mechanism, password, self.salt.clone(), self.iterations);
        verify_slices_are_equal(&others.stored, &self.stored).is_ok()
    }
}

/// The one a client says it is.
pub struct User {
    pub keys: Keys,
    /// Without it the keys are made up. The client gets an answer all the same: a refusal at this point would tell who exists.
    pub known: bool,
}

/// The client is not let in. There is no reason with it, so that none can reach the client.
#[derive(Debug, PartialEq, Eq)]
pub struct Failed;

/// The first message of the client: `n,,n=NAME,r=NONCE`.
#[derive(Debug, PartialEq, Eq)]
pub struct First {
    pub name: String,
    /// What comes before the name. The client repeats it under its proof, so that nobody on the way can change it.
    header: String,
    bare: String,
    nonce: String,
}

impl First {
    pub fn read(message: &[u8]) -> Result<First, Failed> {
        Self::parse(message).ok_or(Failed)
    }

    fn parse(message: &[u8]) -> Option<First> {
        let mut parts = std::str::from_utf8(message).ok()?.splitn(3, ',');
        let (binding, on_behalf, bare) = (parts.next()?, parts.next()?, parts.next()?);
        // `p=` ties the sign-in to the encrypted connection, which is not offered. With `y` the client could, but has seen that.
        if binding != "n" && binding != "y" {
            return None;
        }
        let mut fields = bare.split(',');
        let name = plain(fields.next()?.strip_prefix("n=")?)?;
        let nonce = fields.next()?.strip_prefix("r=")?;
        // Nobody can act for somebody else.
        let itself = on_behalf.is_empty() || plain(on_behalf.strip_prefix("a=")?)? == name;
        let fine =
            itself && !nonce.is_empty() && nonce.bytes().all(|b| b.is_ascii_graphic()) && fields.all(means_nothing);
        let header = format!("{binding},{on_behalf},");
        fine.then(|| First { name, header, bare: bare.to_string(), nonce: nonce.to_string() })
    }

    /// The first message of the server, and what it has to remember until the client sends its proof. `nonce` is a new one each time.
    pub fn answer(self, user: User, nonce: &str) -> (Asked, String) {
        let nonce = self.nonce + nonce;
        let text = format!("r={nonce},s={},i={}", to_base64(&user.keys.salt), user.keys.iterations);
        let expected = format!("c={},r={nonce}", to_base64(self.header.as_bytes()));
        (Asked { name: self.name, user, expected, said: format!("{},{text},", self.bare) }, text)
    }
}

/// The client has to prove now that it knows the password. It has one attempt.
pub struct Asked {
    name: String,
    user: User,
    /// How its message has to begin.
    expected: String,
    /// All that was said until now: the proof is about each word of it.
    said: String,
}

pub struct Welcome {
    pub name: String,
    /// The last message of the server.
    pub message: String,
}

impl Asked {
    /// The last message of the client: `c=HEADER,r=NONCE,p=PROOF`.
    pub fn finish(self, message: &[u8]) -> Result<Welcome, Failed> {
        let (before, proof) = self.parse(message).ok_or(Failed)?;
        let Keys { mechanism, stored, server, .. } = &self.user.keys;
        let said = self.said + before;
        let hidden = mechanism.sign(stored, said.as_bytes());
        let key: Vec<u8> = proof.iter().zip(hidden.as_ref()).map(|(a, b)| a ^ b).collect();
        let right = verify_slices_are_equal(mechanism.digest(&key).as_ref(), stored).is_ok();
        let message = format!("v={}", to_base64(mechanism.sign(server, said.as_bytes()).as_ref()));
        // Everything is calculated by now, so the time does not tell which of the two it was.
        if right & self.user.known { Ok(Welcome { name: self.name, message }) } else { Err(Failed) }
    }

    fn parse<'a>(&self, message: &'a [u8]) -> Option<(&'a str, Vec<u8>)> {
        let (before, proof) = std::str::from_utf8(message).ok()?.rsplit_once(",p=")?;
        let mut more = before.strip_prefix(&self.expected)?.split(',');
        let fine = more.next() == Some("") && more.all(means_nothing);
        let proof = from_base64(proof).filter(|p| p.len() == self.user.keys.mechanism.size())?;
        fine.then_some((before, proof))
    }
}

/// The part of the nonce that the server adds, so that nobody can use an old proof again.
pub fn nonce() -> String {
    to_base64(&random::<24>())
}

pub fn random<const N: usize>() -> [u8; N] {
    let mut bytes = [0; N];
    rand::fill(&mut bytes).expect("the system has no random numbers");
    bytes
}

/// Whether somebody can have this name. A line that begins with # looks switched off, and would still let `#name` in.
pub fn is_name(name: &str) -> bool {
    !name.is_empty() && !name.starts_with('#') && !name.contains(char::is_control)
}

/// The name as it was before the client wrote `=2C` for each comma and `=3D` for each equals sign.
fn plain(text: &str) -> Option<String> {
    let mut parts = text.split('=');
    let mut name = parts.next()?.to_string();
    for part in parts {
        let comma = part.strip_prefix("2C");
        name.push(if comma.is_some() { ',' } else { '=' });
        name += comma.or(part.strip_prefix("3D"))?;
    }
    is_name(&name).then_some(name)
}

/// A field from an extension that this server does not know. It may ignore all of them but `m`.
fn means_nothing(field: &str) -> bool {
    field.split_once('=').is_some_and(|(name, value)| {
        name != "m" && !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphabetic()) && !value.is_empty()
    })
}

pub fn to_base64(bytes: &[u8]) -> String {
    const LETTERS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut text = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for three in bytes.chunks(3) {
        let all = three.iter().fold(0, |all, b| all << 8 | *b as usize) << (8 * (3 - three.len()));
        for i in 0..4 {
            text.push(if i <= three.len() { LETTERS[all >> (18 - 6 * i) & 63] as char } else { '=' });
        }
    }
    text
}

/// Only reads what `to_base64` writes: no spaces, all of the padding, and no bits that get lost.
pub fn from_base64(text: &str) -> Option<Vec<u8>> {
    let mut bytes = Vec::with_capacity(text.len() / 4 * 3);
    for four in text.trim_end_matches('=').as_bytes().chunks(4) {
        let mut all = 0u32;
        for letter in four {
            let value = match letter {
                b'A'..=b'Z' => letter - b'A',
                b'a'..=b'z' => letter - b'a' + 26,
                b'0'..=b'9' => letter - b'0' + 52,
                b'+' => 62,
                b'/' => 63,
                _ => return None,
            };
            all = all << 6 | value as u32;
        }
        all <<= 6 * (4 - four.len());
        bytes.extend(&all.to_be_bytes()[1..four.len()]);
    }
    (to_base64(&bytes) == text).then_some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use Mechanism::*;

    const FIRST: &str = "n,,n=user,r=rOprNGfwEbeRWgbNEkqO";
    const NONCE: &str = "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
    const BEGIN: &str = "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
    /// Mechanism, stored key, server key, proof, signature. The first is from RFC 7677, the second was calculated with Python.
    const VECTORS: [(Mechanism, [&str; 4]); 2] = [
        (
            Sha256,
            [
                "WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=",
                "wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU=",
                "dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=",
                "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=",
            ],
        ),
        (
            Sha512,
            [
                "6AAub3065EYRmyFpM2RNwqK+eGnrkYuEWbXn19LsEmBqzu8QaCXNc1FwpnX9NhH2hK/60dzj9DoO5DvVkOHbvg==",
                "jZHbYjC1aHh0/hKbxyBuGFjDrgjgKTT1esA7awWiKcRZ0o/0b1yWEebBeSVkkCFewf91nLDfKF24mvD5nmE6rA==",
                "gMGXRcevScNtxZ6/8lQYpGtnsNAc3mGcmNomv+xnoOMw+3R2xNJdMNnzMlTN8PPC6wdp6dybEmDYXYTxwnYPJQ==",
                "ZQnYEgWQMFmmsM8aQMF0nDDCy/AgCzkwk8CmMZYcMg0vSVlKDanekLtifDSeVGT4+5ZxXnJq199RVG2rR7N7Zw==",
            ],
        ),
    ];

    fn pencil(mechanism: Mechanism) -> Keys {
        let salt = from_base64("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        Keys::new(mechanism, b"pencil", salt, NonZeroU32::new(FEWEST_ITERATIONS).unwrap())
    }

    fn asked(first: &str, mechanism: Mechanism, known: bool) -> (Asked, String) {
        First::read(first.as_bytes()).unwrap().answer(User { keys: pencil(mechanism), known }, NONCE)
    }

    /// What the client would send after `begin`, for any first message.
    fn with_proof(first: &str, begin: &str, keys: &Keys) -> String {
        let mechanism = keys.mechanism;
        let bare = first.splitn(3, ',').last().unwrap();
        let all = format!("{bare},{},{begin}", asked(first, mechanism, true).1);
        let mut salted = vec![0; mechanism.size()];
        let kind = if mechanism == Sha256 { pbkdf2::PBKDF2_HMAC_SHA256 } else { pbkdf2::PBKDF2_HMAC_SHA512 };
        pbkdf2::derive(kind, pencil(mechanism).iterations, &pencil(mechanism).salt, b"pencil", &mut salted);
        let key = mechanism.sign(&salted, b"Client Key");
        let hidden = mechanism.sign(&keys.stored, all.as_bytes());
        let proof: Vec<u8> = key.as_ref().iter().zip(hidden.as_ref()).map(|(a, b)| a ^ b).collect();
        format!("{begin},p={}", to_base64(&proof))
    }

    fn finish(first: &str, last: &str) -> Option<String> {
        asked(first, Sha256, true).0.finish(last.as_bytes()).ok().map(|w| w.name)
    }

    #[test]
    fn the_examples_come_out_right() {
        for (mechanism, [stored, server, proof, signature]) in VECTORS {
            let keys = pencil(mechanism);
            assert_eq!((to_base64(&keys.stored), to_base64(&keys.server)), (stored.into(), server.into()));
            assert!(keys.fit(b"pencil") && !keys.fit(b"Pencil") && !keys.fit(b""));
            let (asked, text) = asked(FIRST, mechanism, true);
            assert_eq!(text, format!("{},s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096", &BEGIN[7..]));
            assert_eq!(with_proof(FIRST, BEGIN, &pencil(mechanism)), format!("{BEGIN},p={proof}"));
            let welcome = asked.finish(format!("{BEGIN},p={proof}").as_bytes()).ok().unwrap();
            assert_eq!((welcome.name.as_str(), welcome.message), ("user", format!("v={signature}")));
            assert_eq!(Mechanism::named(mechanism.name()), Some(mechanism));
        }
        assert!(["", "PLAIN", "scram-sha-256", "SCRAM-SHA-256-PLUS"].iter().all(|n| Mechanism::named(n).is_none()));
    }

    /// Each bit of the proof counts, and nobody gets in under a name that does not exist, whatever they send.
    #[test]
    fn a_wrong_proof_is_refused() {
        for (mechanism, [_, _, proof, _]) in VECTORS {
            let right = from_base64(proof).unwrap();
            let refused = |proof: &[u8], known| {
                let last = format!("{BEGIN},p={}", to_base64(proof));
                asked(FIRST, mechanism, known).0.finish(last.as_bytes()).err() == Some(Failed)
            };
            assert!(!refused(&right, true) && refused(&right, false));
            for bit in 0..right.len() * 8 {
                let mut wrong = right.clone();
                wrong[bit / 8] ^= 1 << (bit % 8);
                assert!(refused(&wrong, true), "bit {bit}");
            }
            let longer = [&right[..], &[0]].concat();
            assert!(refused(&right[1..], true) && refused(&right[..right.len() - 1], true) && refused(&longer, true));
            assert!(refused(&[], true) && refused(&vec![0; right.len()], true));
        }
        // A proof is worth nothing in the next sign-in.
        let old = with_proof(FIRST, BEGIN, &pencil(Sha256));
        let (next, _) =
            First::read(FIRST.as_bytes()).unwrap().answer(User { keys: pencil(Sha256), known: true }, &nonce());
        assert!(next.finish(old.as_bytes()).is_err());
        assert!(nonce() != nonce() && nonce().len() == 32);
    }

    /// A wrong proof does not show this: each of them makes a key in which all bytes are different.
    #[test]
    fn all_of_the_key_is_compared() {
        for mechanism in Mechanism::ALL {
            for at in 0..mechanism.size() {
                let mut keys = pencil(mechanism);
                keys.stored[at] ^= 1;
                let last = with_proof(FIRST, BEGIN, &keys);
                assert!(!keys.fit(b"pencil"));
                let (asked, _) = First::read(FIRST.as_bytes()).unwrap().answer(User { keys, known: true }, NONCE);
                assert!(asked.finish(last.as_bytes()).is_err(), "byte {at}");
            }
        }
    }

    #[test]
    fn the_first_message_has_to_be_right() {
        let name = |text: &str| First::read(text.as_bytes()).ok().map(|f| f.name);
        for (text, expected) in [
            (FIRST, "user"),
            ("y,,n=user,r=x", "user"),
            ("n,a=user,n=user,r=x", "user"),
            ("n,,n=a=2Cb=3Dc=3D2C,r=x", "a,b=c=2C"),
            ("n,a=a=2Cb,n=a=2Cb,r=x", "a,b"),
            ("n,,n=Jürgen 漢:x,r=!~=x", "Jürgen 漢:x"),
            ("n,,n=user,r=x,tokenauth=true,x=a=b", "user"),
        ] {
            assert_eq!(name(text).as_deref(), Some(expected), "{text}");
        }
        for text in [
            // It wants to tie the sign-in to the connection, or something else that does not exist.
            "p=tls-exporter,,n=user,r=x",
            "p=,,n=user,r=x",
            "N,,n=user,r=x",
            "x,,n=user,r=x",
            ",,n=user,r=x",
            // For somebody else.
            "n,a=admin,n=user,r=x",
            "n,a=User,n=user,r=x",
            "n,a=,n=user,r=x",
            "n,user,n=user,r=x",
            // An extension that the server would have to know.
            "n,,m=x,n=user,r=x",
            "n,,n=user,m=x,r=x",
            "n,,n=user,r=x,m=x",
            // The name.
            "n,,n=,r=x",
            "n,,user,r=x",
            "n,,r=x,n=user",
            "n,,n=a=b,r=x",
            "n,,n=a=2,r=x",
            "n,,n=a=2c,r=x",
            "n,,n=a=,r=x",
            "n,,n=a\0b,r=x",
            "n,,n=a\nb,r=x",
            "n,,n=#user,r=x",
            // The nonce.
            "n,,n=user",
            "n,,n=user,",
            "n,,n=user,r=",
            "n,,n=user,r=a b",
            "n,,n=user,r=a\0",
            "n,,n=user,r=é",
            "n,,n=user,s=x",
            // What comes after it.
            "n,,n=user,r=x,",
            "n,,n=user,r=x,y",
            "n,,n=user,r=x,=y",
            "n,,n=user,r=x,y=",
            "n,,n=user,r=x,1=y",
            // Not even that.
            "",
            ",",
            "n",
            "n,",
            "n,,",
            "\0user\0pencil",
        ] {
            assert_eq!(name(text), None, "{text:?}");
        }
        for rubbish in rubbish() {
            assert!(First::read(&rubbish).is_err());
        }
    }

    #[test]
    fn the_last_message_has_to_be_right() {
        let last = with_proof(FIRST, BEGIN, &pencil(Sha256));
        assert_eq!(finish(FIRST, &last).as_deref(), Some("user"));
        // These are right, too, and the proof fits to what they say.
        for (first, begin) in [
            ("y,,n=user,r=x", format!("c=eSws,r=x{NONCE}")),
            ("n,a=user,n=user,r=x", format!("c=bixhPXVzZXIs,r=x{NONCE}")),
            ("n,,n=user,r=x,a=b", format!("c=biws,r=x{NONCE},ext=p=1")),
        ] {
            assert!(finish(first, &with_proof(first, &begin, &pencil(Sha256))).is_some(), "{first}");
        }
        // The proof fits to each of these, so what is wrong is only the rest.
        for begin in [
            format!("c=eSws,{}", &BEGIN[7..]),
            format!("c=cD10bHMtZXhwb3J0ZXIsLA==,{}", &BEGIN[7..]),
            format!("c=bixhPXVzZXIs,{}", &BEGIN[7..]),
            format!("c=,{}", &BEGIN[7..]),
            format!("c=biw,{}", &BEGIN[7..]),
            format!("c=biws=,{}", &BEGIN[7..]),
            format!("c=Biws,{}", &BEGIN[7..]),
            "c=biws".into(),
            "c=biws,r=".into(),
            "c=biws,r=rOprNGfwEbeRWgbNEkqO".into(),
            format!("c=biws,r={NONCE}"),
            BEGIN.replace("rOpr", "rOpR"),
            BEGIN[..BEGIN.len() - 1].into(),
            format!("{BEGIN}0"),
            format!("{BEGIN},"),
            format!("{BEGIN},m=x"),
            format!("{BEGIN},x"),
            format!("m=x,{BEGIN}"),
            format!("{},c=biws", &BEGIN[7..]),
            format!(" {BEGIN}"),
        ] {
            assert_eq!(finish(FIRST, &with_proof(FIRST, &begin, &pencil(Sha256))), None, "{begin}");
        }
        for end in 0..last.len() {
            assert_eq!(finish(FIRST, &last[..end]), None, "{end}");
        }
        let half = &last[..last.len() - 1];
        for wrong in
            [BEGIN, &format!("{last}="), &format!("{last},x=y"), &format!("{last}\0"), &format!("{half}\n="), ""]
        {
            assert_eq!(finish(FIRST, wrong), None, "{wrong:?}");
        }
        for rubbish in rubbish() {
            assert!(asked(FIRST, Sha256, true).0.finish(&rubbish).is_err());
        }
    }

    /// 8 KB each, some of them with a beginning that is right.
    fn rubbish() -> Vec<Vec<u8>> {
        let letters: Vec<u8> = random::<8192>().iter().map(|b| b"n=r,p=ac+/A"[*b as usize % 11]).collect();
        let proof = [BEGIN.as_bytes(), b",p=", &[b'A'; 8192]].concat();
        vec![random::<8192>().to_vec(), letters, vec![0; 8192], vec![b','; 8192], vec![b'='; 8192], proof]
    }

    #[test]
    fn base64_is_strict() {
        for (bytes, text) in
            [("", ""), ("f", "Zg=="), ("fo", "Zm8="), ("foo", "Zm9v"), ("foob", "Zm9vYg=="), ("fooba", "Zm9vYmE=")]
        {
            assert_eq!((to_base64(bytes.as_bytes()).as_str(), from_base64(text)), (text, Some(bytes.into())));
        }
        assert_eq!(
            (to_base64(&[0xfb, 0xff, 0xfe]).as_str(), from_base64("+//+")),
            ("+//+", Some(vec![0xfb, 0xff, 0xfe]))
        );
        for length in 0..100 {
            let bytes = &random::<100>()[..length];
            assert_eq!(from_base64(&to_base64(bytes)).as_deref(), Some(bytes));
        }
        for text in [
            "Z", "Zg", "Zg=", "Zg===", "Zh==", "Zm9=", "Zm8", "Zm9v=", "Zm9v==", "Zm9v====", "=", "==", "====", "Z===",
            "=Zg=", "Zg==Zg==", "Zm9v\n", " Zm9v", "Zm 9v", "Zm-_", "Zm9v\0", "Zm9é",
        ] {
            assert_eq!(from_base64(text), None, "{text:?}");
        }
    }
}
