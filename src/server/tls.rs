//! Encrypted connections. rustls does the cryptography, and the threads that own the sockets do the rest. A session has no buffers of its own:
//! what arrives is opened where it was read, and what goes out is sealed right before it is sent.
use rustls::{
    RootCertStore, ServerConfig,
    crypto::{
        CryptoProvider,
        aws_lc_rs::{
            Ticketer, default_provider,
            kx_group::{SECP256R1, X25519, X25519MLKEM768},
        },
    },
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::{UnbufferedServerConnection, WebPkiClientVerifier},
    unbuffered::{ConnectionState as Next, EncodeError, UnbufferedStatus},
};
use std::{
    fs,
    hash::{BuildHasher, RandomState},
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};

/// So much of what is said fits into one record.
pub const RECORD: usize = 16 << 10;
/// A sealed record is longer by less than this, also if new keys are announced in front of it.
pub const EXTRA: usize = 128;

/// The encrypted port.
pub struct Tls {
    pub listen: SocketAddr,
    /// The certificate, followed by those that vouch for it.
    pub cert: PathBuf,
    pub key: PathBuf,
    /// Every client has to show a certificate that is signed by one of these.
    pub client_ca: Option<PathBuf>,
    /// How often to look whether the files have changed.
    pub look: Duration,
    /// How long it may take until both sides have their keys. After that the client has to go.
    pub patience: Duration,
}

type Contents = Result<Vec<Vec<u8>>, String>;

impl Tls {
    fn read(&self) -> Contents {
        let files = [Some(&self.cert), Some(&self.key), self.client_ca.as_ref()];
        let read = |f: &PathBuf| fs::read(f).map_err(|e| format!("{} cannot be read: {e}", f.display()));
        files.into_iter().flatten().map(read).collect()
    }

    /// What is said about an error never repeats what is in a file, as that could be the key.
    fn config(&self, files: &[Vec<u8>]) -> Result<Arc<ServerConfig>, String> {
        let certificates = |file: &Path, pem: &[u8]| {
            let all = CertificateDer::pem_slice_iter(pem).collect::<Result<Vec<_>, _>>();
            let all = all.ok().filter(|all| !all.is_empty());
            all.ok_or(format!("{} has no certificate that can be read", file.display()))
        };
        let chain = certificates(&self.cert, &files[0])?;
        let key = PrivateKeyDer::from_pem_slice(&files[1])
            .map_err(|_| format!("{} has no private key that can be read", self.key.display()))?;
        // First the one that stays safe if one of its two halves is broken, also by a quantum computer. No P-384: rustls would put it before X25519,
        // whatever the order here, and a client that has sent only its share for X25519 would have to begin again.
        let kx_groups = vec![X25519MLKEM768, X25519, SECP256R1];
        let provider = Arc::new(CryptoProvider { kx_groups, ..default_provider() });
        let config = ServerConfig::builder_with_provider(provider.clone());
        let config = config.with_safe_default_protocol_versions().map_err(|e| e.to_string())?;
        let config = match &self.client_ca {
            None => config.with_no_client_auth(),
            Some(file) => {
                let mut roots = RootCertStore::empty();
                let unusable = format!("{} has a certificate that cannot vouch for clients", file.display());
                for c in certificates(file, &files[2])? {
                    roots.add(c).map_err(|_| unusable.clone())?;
                }
                let verifier = WebPkiClientVerifier::builder_with_provider(roots.into(), provider).build();
                config.with_client_cert_verifier(verifier.map_err(|_| unusable)?)
            }
        };
        let mut config = config.with_single_cert(chain, key).map_err(|e| {
            format!(
                "the key in {} cannot be used with the certificate in {}: {e}",
                self.key.display(),
                self.cert.display()
            )
        })?;
        // Whoever comes back shows a ticket, so the server does not have to remember anybody. Each new certificate has its own keys for them.
        config.ticketer = Ticketer::new().map_err(|e| e.to_string())?;
        Ok(config.into())
    }
}

/// What new connections begin with. The others go on with what they have.
pub struct Keys {
    pub tls: Tls,
    now: Mutex<Arc<ServerConfig>>,
    hasher: RandomState,
    seen: u64,
}

impl Keys {
    pub fn new(tls: Tls) -> Result<Keys, String> {
        let (hasher, files) = (RandomState::new(), tls.read());
        let seen = hasher.hash_one(&files);
        Ok(Keys { now: Mutex::new(tls.config(&files?)?), tls, hasher, seen })
    }

    /// Looks for new files again and again. If they are broken, that is said once, and what was there before stays.
    pub fn watch(&self) {
        let mut seen = self.seen;
        loop {
            thread::sleep(self.tls.look);
            let files = self.tls.read();
            let now = self.hasher.hash_one(&files);
            if std::mem::replace(&mut seen, now) == now {
                continue;
            }
            match files.and_then(|files| self.tls.config(&files)) {
                Ok(config) => *self.now.lock().unwrap() = config,
                Err(why) => eprintln!("The new certificate is not used, and the one from before stays: {why}."),
            }
        }
    }
}

pub struct Session {
    session: UnbufferedServerConnection,
    /// The beginning of a record that is not complete. It does not count as load: enough clients that never send the rest would stop all reading.
    partial: Vec<u8>,
}

impl Session {
    pub fn new(keys: &Keys) -> Option<Box<Session>> {
        let config = keys.now.lock().unwrap().clone();
        Some(Box::new(Session { session: UnbufferedServerConnection::new(config).ok()?, partial: Vec::new() }))
    }

    /// Whether both sides have their keys.
    pub fn is_ready(&self) -> bool {
        !self.session.is_handshaking()
    }

    /// Puts there what is left from the last time. The next bytes go behind it.
    pub fn begin(&self, to: &mut [u8]) -> usize {
        to[..self.partial.len()].copy_from_slice(&self.partial);
        self.partial.len()
    }

    /// Opens what has arrived. What the client says goes to `plain`, and what the session has to say itself to `words`. False if that was the
    /// end, because the client has said so or because nobody can read it.
    pub fn hear(&mut self, sealed: &mut [u8], words: &mut Vec<u8>, mut plain: impl FnMut(&[u8])) -> bool {
        let (mut at, mut failed) = (0, false);
        loop {
            let UnbufferedStatus { mut discard, state, .. } = self.session.process_tls_records(&mut sealed[at..]);
            let mut open = None;
            match state {
                Ok(Next::ReadTraffic(mut records)) => {
                    while let Some(Ok(r)) = records.next_record() {
                        discard += r.discard;
                        plain(r.payload);
                    }
                }
                Ok(Next::EncodeTlsData(mut data)) => {
                    // Without any room it tells how much it needs.
                    if let Err(EncodeError::InsufficientSize(e)) = data.encode(&mut []) {
                        let from = words.len();
                        words.resize(from + e.required_size, 0);
                        let _ = data.encode(&mut words[from..]);
                    }
                }
                Ok(Next::TransmitTlsData(data)) => data.done(),
                Ok(Next::WriteTraffic(_) | Next::BlockedHandshake) => open = Some(true),
                Err(_) => failed = true,
                _ => open = Some(false),
            }
            // After a fault only the words that tell the client why are still to come. It must not see the same bytes again.
            if failed && !self.session.wants_write() {
                open = Some(false);
            }
            at += discard;
            if let Some(open) = open {
                self.partial = if open { sealed[at..].to_vec() } else { Vec::new() };
                return open;
            }
        }
    }

    /// Seals at most one record. Returns how long it is then.
    pub fn seal(&mut self, plain: &[u8], to: &mut [u8]) -> io::Result<usize> {
        // The session may still refer to what is left, so it has to see that each time.
        match self.session.process_tls_records(&mut self.partial).state {
            Ok(Next::WriteTraffic(mut w)) => w.encrypt(plain, to).map_err(io::Error::other),
            _ => Err(io::ErrorKind::NotConnected.into()),
        }
    }

    /// The words that say that nothing comes after them.
    pub fn end(&mut self, to: &mut [u8]) -> usize {
        match self.session.process_tls_records(&mut self.partial).state {
            Ok(Next::WriteTraffic(mut w)) => w.queue_close_notify(to).unwrap_or(0),
            _ => 0,
        }
    }
}
