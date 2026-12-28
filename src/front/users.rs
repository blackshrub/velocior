//! The file with those who may sign in. It has one line for each name and mechanism, and `velocior user` prints them:
//!
//! `NAME:SCRAM-SHA-256:8192:SALT:STOREDKEY:SERVERKEY`
//!
//! The salt and the keys are base64. The fields are counted from the right, so a name may hold a colon.
//!
//! `NAME:ROLE:readers`
//!
//! gives a user a role. It takes one line for each.
use super::scram::{FEWEST_ITERATIONS, Keys, Mechanism, User, from_base64, is_name, random, to_base64};
use aws_lc_rs::{constant_time::verify_slices_are_equal, hkdf, hmac};
use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    num::NonZeroU32,
};

/// What new lines get.
const ITERATIONS: NonZeroU32 = NonZeroU32::new(8192).unwrap();
const SALT: usize = 16;

/// A line that cannot be used. It goes to a log, so it never says what is in the line.
#[derive(Debug, PartialEq, Eq)]
pub struct Bad {
    pub line: usize,
    pub why: &'static str,
}

impl fmt::Display for Bad {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "line {}: {}", self.line, self.why)
    }
}

pub struct Users {
    /// For the digests of names. It has to be the same after a restart, or the salts of names that do not exist change and all others stay.
    secret: hmac::Key,
    /// For each mechanism, in the order of their digests.
    all: [Vec<Entry>; Mechanism::ALL.len()],
    /// Those who have a role, for `core::pass::Roles`.
    pub roles: HashMap<Box<str>, Vec<Box<str>>>,
}

struct Entry {
    digest: [u8; 32],
    name: Box<str>,
    line: usize,
    keys: Keys,
}

impl Users {
    /// Reads the whole file or nothing: with half of it, somebody would be locked out and nobody would know why.
    pub fn read(file: &[u8], secret: &[u8; 32]) -> Result<Users, Bad> {
        let secret = hmac::Key::new(hmac::HMAC_SHA256, secret);
        let mut users = Users { secret, all: Default::default(), roles: Default::default() };
        let mut roles = Vec::new();
        let text = file.strip_suffix(b"\n").unwrap_or(file);
        if text.is_empty() {
            return Err(Bad { line: 1, why: "there is no user in the file" });
        }
        for (line, bytes) in (1..).zip(text.split(|b| *b == b'\n')) {
            let bytes = bytes.strip_suffix(b"\r").unwrap_or(bytes);
            let text = std::str::from_utf8(bytes).map_err(|_| Bad { line, why: "it is not UTF-8" })?;
            // No key is as short as this word.
            if let Some((name, role)) =
                text.rsplit_once(':').and_then(|(l, role)| Some((l.strip_suffix(":ROLE")?, role)))
            {
                roles.push((line, name, role));
                continue;
            }
            let entry = entry(text);
            let (name, keys) = entry.map_err(|why| Bad { line, why })?;
            let digest = users.digest(keys.mechanism, name);
            users.all[keys.mechanism as usize].push(Entry { digest, name: name.into(), line, keys });
        }
        for list in &mut users.all {
            list.sort_by_key(|e| e.digest);
            if let Some(two) = list.windows(2).find(|two| two[0].digest == two[1].digest) {
                return Err(Bad { line: two[1].line, why: "this name has a line for this mechanism already" });
            }
        }
        for (line, name, role) in roles {
            if !users.has(name) {
                return Err(Bad { line, why: "there is no line with a password for the user of this role" });
            }
            if !is_name(role) {
                return Err(Bad { line, why: "a role cannot be empty, begin with # or hold control characters" });
            }
            users.roles.entry(format!("User:{name}").into()).or_default().push(format!("Role:{role}").into());
        }
        Ok(users)
    }

    pub fn has(&self, name: &str) -> bool {
        Mechanism::ALL.iter().any(|m| self.look_up(*m, name).known)
    }

    /// How many lines with a password there are.
    pub fn count(&self) -> usize {
        self.all.iter().map(Vec::len).sum()
    }

    /// Everybody who may sign in, with the mechanisms and their iterations.
    pub fn list(&self) -> BTreeMap<&str, Vec<(Mechanism, u32)>> {
        let mut all = BTreeMap::<_, Vec<_>>::new();
        for e in self.all.iter().flatten() {
            all.entry(&*e.name).or_default().push((e.keys.mechanism, e.keys.iterations.get()));
        }
        all
    }

    /// Who has this name. For a name that does not exist it is a user that looks real: always with the same salt, and with the length and the
    /// iterations of one who exists. It costs the same, so neither the answer nor the time tells which names there are.
    pub fn look_up(&self, mechanism: Mechanism, name: &str) -> User {
        let (list, digest) = (&self.all[mechanism as usize], self.digest(mechanism, name));
        // A name that exists finds itself, any other one the next in this order. That stays the same when others come and go.
        let near = list.get(list.partition_point(|e| e.digest < digest)).or(list.first());
        let known = near.is_some_and(|e| verify_slices_are_equal(&e.digest, &digest).is_ok());
        let near = near.map(|e| e.keys.clone());
        let (salt, iterations) = near.as_ref().map_or((SALT, ITERATIONS), |k| (k.salt.len(), k.iterations));
        let mut bytes = vec![0; salt + 2 * mechanism.size()];
        let source = hkdf::Prk::new_less_safe(hkdf::HKDF_SHA256, &digest);
        source
            .expand(&[], Length(bytes.len()))
            .and_then(|all| all.fill(&mut bytes))
            .expect("a salt is never that long");
        let server = bytes.split_off(salt + mechanism.size());
        let stored = bytes.split_off(salt);
        let made_up = Keys { mechanism, iterations, salt: bytes, stored, server };
        User { keys: near.filter(|_| known).unwrap_or(made_up), known }
    }

    /// Whether this is the password of the user, for a client that sends it as it is. One of the lines with the name has to fit.
    ///
    /// All mechanisms in the file have their turn, whatever the name is. So the time does not tell which names there are, or what they have.
    pub fn fit(&self, name: &str, password: &[u8]) -> bool {
        let mut fits = false;
        for mechanism in Mechanism::ALL.into_iter().filter(|m| !self.all[*m as usize].is_empty()) {
            let user = self.look_up(mechanism, name);
            fits |= user.keys.fit(password) & user.known;
        }
        fits
    }

    fn digest(&self, mechanism: Mechanism, name: &str) -> [u8; 32] {
        let tag = hmac::sign(&self.secret, format!("{}:{name}", mechanism.name()).as_bytes());
        tag.as_ref().try_into().unwrap()
    }
}

struct Length(usize);

impl hkdf::KeyType for Length {
    fn len(&self) -> usize {
        self.0
    }
}

fn entry(line: &str) -> Result<(&str, Keys), &'static str> {
    let mut fields = line.rsplitn(6, ':');
    let mut next = || fields.next().ok_or("it is not NAME:MECHANISM:ITERATIONS:SALT:STOREDKEY:SERVERKEY");
    let (server, stored, salt, iterations, mechanism, name) = (next()?, next()?, next()?, next()?, next()?, next()?);
    if !is_name(name) {
        return Err("a name cannot be empty, begin with # or hold control characters");
    }
    let mechanism = Mechanism::named(mechanism).ok_or("the mechanism has to be SCRAM-SHA-256 or SCRAM-SHA-512")?;
    let iterations = iterations.parse().ok().filter(|i: &NonZeroU32| i.get() >= FEWEST_ITERATIONS);
    let salt = from_base64(salt).filter(|s| (1..=1024).contains(&s.len()));
    let key = |text| from_base64(text).filter(|k| k.len() == mechanism.size()).ok_or("a key is not valid");
    let keys = Keys {
        mechanism,
        iterations: iterations.ok_or("it needs 4096 iterations or more")?,
        salt: salt.ok_or("the salt is not valid")?,
        stored: key(stored)?,
        server: key(server)?,
    };
    Ok((name, keys))
}

/// The line for a new user, or for a new password.
pub fn new_line(name: &str, mechanism: Mechanism, password: &str) -> String {
    line(name, &Keys::new(mechanism, password.as_bytes(), random::<SALT>().to_vec(), ITERATIONS))
}

fn line(name: &str, keys: &Keys) -> String {
    let [salt, stored, server] = [&keys.salt, &keys.stored, &keys.server].map(|b| to_base64(b));
    format!("{name}:{}:{}:{salt}:{stored}:{server}", keys.mechanism.name(), keys.iterations)
}

#[cfg(test)]
mod tests {
    use super::*;
    use Mechanism::*;

    const SECRET: &[u8; 32] = &[7; 32];

    fn read(text: &str) -> Users {
        Users::read(text.as_bytes(), SECRET).map_err(|e| e.to_string()).unwrap()
    }

    /// A line with as many iterations and as long a salt as given.
    fn with(name: &str, mechanism: Mechanism, iterations: u32, salt: usize) -> String {
        line(name, &Keys::new(mechanism, name.as_bytes(), vec![b'#'; salt], NonZeroU32::new(iterations).unwrap()))
    }

    #[test]
    fn it_reads_what_it_writes() {
        let lines = [("ann", Sha256), ("ann", Sha512), ("a:SCRAM-SHA-256:8192:b", Sha256), ("Jürgen, 漢=", Sha512)]
            .map(|(name, mechanism)| (name, mechanism, new_line(name, mechanism, &format!("{name}'s password"))));
        let text = lines.each_ref().map(|l| l.2.as_str());
        for file in [text.join("\n"), text.join("\n") + "\n", text.join("\r\n") + "\r\n"] {
            let users = read(&file);
            for (name, mechanism, _) in &lines {
                let user = users.look_up(*mechanism, name);
                assert!(
                    user.known
                        && user.keys.mechanism == *mechanism
                        && user.keys.fit(format!("{name}'s password").as_bytes())
                );
                assert_eq!((user.keys.iterations.get(), user.keys.salt.len()), (8192, 16));
            }
            assert!(
                !users.look_up(Sha256, "Jürgen, 漢=").known
                    && !users.look_up(Sha256, "Ann").known
                    && !users.look_up(Sha256, "").known
            );
        }
        assert_ne!(new_line("ann", Sha256, "x"), new_line("ann", Sha256, "x"));
    }

    #[test]
    fn a_bad_line_is_refused_by_its_number() {
        let (good, long) = (with("ann", Sha256, 4096, 16), with("ann", Sha512, 4096, 16));
        let field = |at: usize, new: &str| {
            let mut fields: Vec<_> = good.split(':').collect();
            fields[at] = new;
            fields.join(":").replace("ann:", "HIDDEN:")
        };
        let short = to_base64(&[7; 31]);
        for (line, why) in [
            (String::new(), "it is not NAME"),
            ("# those of the office".into(), "it is not NAME"),
            (field(0, "").replacen("HIDDEN:", "", 1), "a name"),
            (good.replacen("ann:", "", 1), "it is not NAME"),
            (format!("#{good}"), "a name"),
            (field(0, "a\tb"), "a name"),
            (field(1, "PLAIN"), "the mechanism"),
            (field(1, "scram-sha-256"), "the mechanism"),
            (field(1, "SCRAM-SHA-512"), "a key"),
            (long.replace("SHA-512", "SHA-256"), "a key"),
            (field(2, "4095"), "it needs 4096"),
            (field(2, "0"), "it needs 4096"),
            (field(2, "-8192"), "it needs 4096"),
            (field(2, "4294967296"), "it needs 4096"),
            (field(2, ""), "it needs 4096"),
            (field(3, ""), "the salt"),
            (field(3, "W22ZaJ0SNY7soEsUEjb6gQ"), "the salt"),
            (field(3, &to_base64(&[7; 1025])), "the salt"),
            (field(4, &short), "a key"),
            (field(5, &short), "a key"),
            (field(5, ""), "a key"),
            (format!("{good} "), "a key"),
            (good[..good.len() - 1].into(), "a key"),
            (with("bob", Sha256, 5000, 8), "this name has a line"),
            ("HIDDEN:ROLE:readers".into(), "there is no line"),
            ("ROLE:readers".into(), "it is not NAME"),
            ("bob:ROLE:".into(), "a role"),
            ("bob:ROLE:#readers".into(), "a role"),
            ("bob:role:readers".into(), "it is not NAME"),
        ] {
            let file = [&with("bob", Sha256, 4096, 16), &long, &line, &with("carl", Sha256, 4096, 16)]
                .map(|l| l.as_str())
                .join("\n");
            let bad = Users::read(file.as_bytes(), SECRET).err().unwrap();
            assert!(bad.line == 3 && bad.why.starts_with(why), "{line:?}: {bad}");
            assert!(line.is_empty() || !bad.to_string().contains(&line) && !bad.to_string().contains("HIDDEN"));
        }
        for (file, line) in [(&b""[..], 1), (b"\n", 1), (b"\n\n", 1), (&[good.as_bytes(), b"\n\xff:x"].concat(), 2)] {
            assert_eq!(Users::read(file, SECRET).err().map(|b| b.line), Some(line));
        }
    }

    #[test]
    fn roles_are_in_the_file_too() {
        let users = with("a:b", Sha512, 4096, 16);
        let file = format!(
            "ann:ROLE:readers\n{}\n{users}\na:b:ROLE:x:ROLE:y\nann:ROLE:the office",
            with("ann", Sha256, 4096, 16)
        );
        assert_eq!(Users::read(file.as_bytes(), SECRET).err().map(|b| b.line), Some(4));
        let users = read(&file.replace("x:ROLE:", ""));
        let of = |name: &str| users.roles.get(name).map_or(Vec::new(), |r| r.iter().map(|r| &**r).collect());
        assert_eq!(
            [of("User:ann"), of("User:a:b"), of("ann")],
            [vec!["Role:readers", "Role:the office"], vec!["Role:y"], vec![]]
        );
        assert!(users.has("ann") && users.has("a:b") && !users.has("a"));
    }

    /// Nobody can find out by asking which names there are.
    #[test]
    fn a_name_that_does_not_exist_looks_like_one_that_does() {
        let of = |users: &Users, mechanism, name: &str| {
            let User { keys, known } = users.look_up(mechanism, name);
            assert!(!known && keys.stored.len() == mechanism.size() && keys.server.len() == mechanism.size());
            (keys.salt.len(), keys.iterations.get(), keys.salt, keys.stored, keys.server)
        };
        let file =
            [with("ann", Sha256, 5000, 20), with("bob", Sha256, 6000, 24), with("carl", Sha512, 7000, 28)].join("\n");
        let (users, again) = (read(&file), read(&file));
        let other = Users::read(file.as_bytes(), &[8; 32]).ok().unwrap();
        let more = read(&format!("{file}\n{}", with("dora", Sha512, 7000, 28)));
        let mut seen = std::collections::BTreeSet::new();
        for i in 0..200 {
            let name = format!("nobody{i}");
            let made_up = of(&users, Sha256, &name);
            // The same answer each time, also after a restart, and one that nobody else can calculate.
            assert!(made_up == of(&users, Sha256, &name) && made_up == of(&again, Sha256, &name));
            assert_ne!(made_up.2[..20], of(&other, Sha256, &name).2[..20]);
            // New users do not change it either, as long as theirs are like the others.
            let long = of(&users, Sha512, &name);
            assert!(
                (long.0, long.1) == (28, 7000) && long == of(&more, Sha512, &name) && long.2[..20] != made_up.2[..20]
            );
            seen.insert(made_up);
        }
        assert_eq!(seen.len(), 200);
        let shapes: std::collections::BTreeSet<_> = seen.iter().map(|m| (m.0, m.1)).collect();
        assert_eq!(shapes.into_iter().collect::<Vec<_>>(), [(20, 5000), (24, 6000)]);
        // Neither the salt of somebody else, nor the keys. And without anybody it looks like a new line.
        assert!(seen.iter().all(|m| m.2.iter().any(|b| *b != b'#') && m.3 != users.look_up(Sha256, "ann").keys.stored));
        let nobody = of(&read(&with("ann", Sha256, 5000, 20)), Sha512, "ann");
        assert_eq!((nobody.0, nobody.1), (16, 8192));
    }
}
