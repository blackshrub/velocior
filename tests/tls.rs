//! The encrypted port with real sockets and a client that is written by others. What is said there has to be the same as on the plain port.
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use rustls::{
    ClientConfig, ClientConnection, HandshakeKind, RootCertStore, StreamOwned, SupportedProtocolVersion,
    crypto::{
        CryptoProvider, SupportedKxGroup,
        aws_lc_rs::{
            default_provider,
            kx_group::{SECP256R1, SECP384R1, X25519, X25519MLKEM768},
        },
    },
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    version::{TLS12, TLS13},
};
use std::{
    fs,
    io::{self, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};
use velocior::{
    core::Settings,
    protocol::{
        batch,
        messages::*,
        request,
        wire::{Message, Records},
    },
    server::{Options, Tls, start},
};

const TOPIC: &str = "t";
type Signer = CertifiedIssuer<'static, KeyPair>;
type Groups<'a> = &'a [&'static dyn SupportedKxGroup];
/// A certificate and its key, as they are in files.
type Pair = (String, String);

/// Vouches for certificates. All of them have the same name.
fn signer() -> Signer {
    let mut p = CertificateParams::default();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    CertifiedIssuer::self_signed(p, KeyPair::generate().unwrap()).unwrap()
}

fn signed(by: &Signer) -> Pair {
    let key = KeyPair::generate().unwrap();
    let c = CertificateParams::new(["localhost".to_string()]).unwrap().signed_by(&key, by).unwrap();
    (c.pem(), key.serialize_pem())
}

/// It runs until the test program ends, so its folder stays there until the next time.
struct Server {
    plain: SocketAddr,
    secure: SocketAddr,
    folder: PathBuf,
    signer: Signer,
}

impl Server {
    fn new(name: &str, change: impl FnOnce(&mut Options)) -> Server {
        let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join("tls").join(name);
        let _ = fs::remove_dir_all(&folder);
        fs::create_dir_all(&folder).unwrap();
        let local = ([127, 0, 0, 1], 0).into();
        let signer = signer();
        fs::write(folder.join("ca"), signer.pem()).unwrap();
        certify(&folder, &signed(&signer));
        let tls = Tls {
            listen: local,
            cert: folder.join("cert"),
            key: folder.join("key"),
            client_ca: None,
            look: Duration::from_millis(50),
            patience: Duration::from_secs(20),
        };
        let settings = Settings { durable: false, ..Default::default() };
        let data = folder.join("data");
        let mut options = Options {
            listen: local,
            tls: Some(tls),
            users: None,
            data,
            threads: 4,
            memory: 64 << 20,
            settings,
            metrics: None,
        };
        change(&mut options);
        let (plain, secure) = start(options).unwrap();
        let server = Server { plain, secure: secure.unwrap(), folder, signer };
        let mut c = server.plain();
        use create_topics_request::*;
        let topic = CreatableTopic { name: TOPIC, num_partitions: 1, replication_factor: 1, ..Default::default() };
        c.ask(&CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() }, 5).unwrap();
        c.answer().unwrap();
        server
    }

    fn plain(&self) -> Client<Wire> {
        Client { stream: wire(self.plain, usize::MAX), said: 0 }
    }

    fn config(
        &self,
        groups: Groups,
        version: &'static SupportedProtocolVersion,
        own: Option<Pair>,
    ) -> Arc<ClientConfig> {
        let mut roots = RootCertStore::empty();
        roots.add(self.signer.der().clone()).unwrap();
        let provider = CryptoProvider { kx_groups: groups.to_vec(), ..default_provider() };
        let config = ClientConfig::builder_with_provider(provider.into()).with_protocol_versions(&[version]).unwrap();
        let config = config.with_root_certificates(roots);
        let config = match own {
            None => config.with_no_client_auth(),
            Some((cert, key)) => {
                let cert = CertificateDer::from_pem_slice(cert.as_bytes()).unwrap();
                config
                    .with_client_auth_cert(vec![cert], PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap())
                    .unwrap()
            }
        };
        config.into()
    }

    /// An encrypted connection that gives and takes at most so many bytes at once.
    fn connect(&self, config: &Arc<ClientConfig>, most: usize) -> Client<Secure> {
        let session = ClientConnection::new(config.clone(), "localhost".try_into().unwrap()).unwrap();
        Client { stream: StreamOwned::new(session, wire(self.secure, most)), said: 0 }
    }

    fn client(&self) -> Client<Secure> {
        self.connect(&self.config(&[X25519MLKEM768], &TLS13, None), usize::MAX)
    }
}

/// Each file is there completely or not at all, but the server may see only one of them at first.
fn certify(folder: &Path, (cert, key): &Pair) {
    for (name, content) in [("cert", cert), ("key", key)] {
        fs::write(folder.join("new"), content).unwrap();
        fs::rename(folder.join("new"), folder.join(name)).unwrap();
    }
}

struct Wire(TcpStream, usize);
type Secure = StreamOwned<ClientConnection, Wire>;

fn wire(to: SocketAddr, most: usize) -> Wire {
    let stream = TcpStream::connect(to).unwrap();
    stream.set_nodelay(true).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    Wire(stream, most)
}

impl Read for Wire {
    fn read(&mut self, to: &mut [u8]) -> io::Result<usize> {
        let n = to.len().min(self.1);
        self.0.read(&mut to[..n])
    }
}

impl Write for Wire {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.0.write(&b[..b.len().min(self.1)])
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct Client<S> {
    stream: S,
    said: i32,
}

/// Bytes that nobody can make shorter, and others for each number.
fn records(n: i64, size: usize) -> Vec<u8> {
    let word = |i: i64| (n << 32 | i).wrapping_mul(0x5851_f42d_4c95_7f2d).to_le_bytes();
    let value: Vec<u8> = (0..size.div_ceil(8) as i64).flat_map(word).take(size).collect();
    batch::build(&[(1, b"", &value)], -1, -1, -1)
}

impl<S: Read + Write> Client<S> {
    fn ask<'a>(&mut self, message: &impl Message<'a>, version: i16) -> io::Result<()> {
        self.said += 1;
        self.stream.write_all(&request::ask(message, version, self.said, "test"))
    }

    /// The next answer as it came.
    fn answer(&mut self) -> io::Result<Vec<u8>> {
        let mut len = [0; 4];
        self.stream.read_exact(&mut len)?;
        let mut b = vec![0; u32::from_be_bytes(len) as usize];
        self.stream.read_exact(&mut b).map(|_| b)
    }

    fn produce(&mut self, records: &[u8]) -> io::Result<()> {
        use produce_request::*;
        let partition_data = vec![PartitionProduceData { index: 0, records: Records::Here(records) }];
        let topic_data = vec![TopicProduceData { name: TOPIC, partition_data, ..Default::default() }];
        self.ask(&ProduceRequest { acks: -1, timeout_ms: 1000, topic_data, ..Default::default() }, 7)
    }

    /// The place of the records that were sent first of those without a confirmation.
    fn stored(&mut self) -> io::Result<i64> {
        let b = self.answer()?;
        let (_, r): (_, ProduceResponse<'_>) = request::hear(&b, 7).expect("an answer that cannot be read");
        let p = &r.responses[0].partition_responses[0];
        assert_eq!(p.error_code, 0);
        Ok(p.base_offset)
    }

    fn store(&mut self, n: i64, size: usize) -> io::Result<i64> {
        self.produce(&records(n, size))?;
        self.stored()
    }

    fn fetch(&mut self, fetch_offset: i64, most: i32) -> io::Result<()> {
        use fetch_request::*;
        let partitions = vec![FetchPartition { fetch_offset, partition_max_bytes: most, ..Default::default() }];
        let topics = vec![FetchTopic { topic: TOPIC, partitions, ..Default::default() }];
        self.ask(&FetchRequest { max_wait_ms: 60_000, min_bytes: 1, max_bytes: most, topics, ..Default::default() }, 11)
    }
}

impl Client<Secure> {
    /// What the server would get next if the client said this now.
    fn sealed(&mut self, plain: &[u8]) -> Vec<u8> {
        let (conn, mut all) = (&mut self.stream.conn, Vec::new());
        conn.writer().write_all(plain).unwrap();
        while conn.wants_write() {
            conn.write_tls(&mut all).unwrap();
        }
        all
    }
}

/// How many batches are in the answer, which begins with number `first`. All have to be as they were sent.
fn count(answer: &[u8], first: i64, size: impl Fn(i64) -> usize) -> i64 {
    let (_, r): (_, FetchResponse<'_>) = request::hear(answer, 11).expect("an answer that cannot be read");
    let Records::Here(all) = r.responses[0].partitions[0].records else { panic!("no records") };
    let mut n = first;
    for (b, bytes) in batch::split(all) {
        let sent = records(n, size(n));
        assert!(b.base == n && bytes[batch::COVERED..] == sent[batch::COVERED..], "record {n} is another one");
        n += 1;
    }
    n - first
}

const ALL: Groups<'static> = &[X25519MLKEM768, X25519, SECP256R1, SECP384R1];

#[test]
fn both_ports_say_the_same() {
    let server = Server::new("same", |_| {});
    let (mut plain, mut all) = (server.plain(), 0);
    let size = |n: i64| [10, 1000, 16_000, 16_384, 40_000, 1_000_000][n as usize % 6];
    let ways: [(Groups, _, &dyn SupportedKxGroup); 6] = [
        (&[X25519MLKEM768], &TLS13, X25519MLKEM768),
        (ALL, &TLS13, X25519MLKEM768),
        // Such a client sends its share for the first one only, and must not be asked for another.
        (&[X25519, SECP384R1, SECP256R1], &TLS13, X25519),
        (&[SECP256R1], &TLS13, SECP256R1),
        (&[X25519, SECP384R1], &TLS12, X25519),
        (&[SECP256R1], &TLS12, SECP256R1),
    ];
    for (groups, version, group) in ways {
        let config = server.config(groups, version, None);
        for kind in [HandshakeKind::Full, HandshakeKind::Resumed] {
            let mut c = server.connect(&config, usize::MAX);
            (all..all + 6).for_each(|n| c.produce(&records(n, size(n))).unwrap());
            (all..all + 6).for_each(|n| assert_eq!(c.stored().unwrap(), n));
            let conn = &c.stream.conn;
            assert_eq!((conn.handshake_kind(), conn.protocol_version()), (Some(kind), Some(version.version)));
            if kind == HandshakeKind::Full {
                assert_eq!(conn.negotiated_key_exchange_group().unwrap().name(), group.name());
            }
            // The next one is stored on the plain port.
            assert_eq!(plain.store(all + 6, size(all + 6)).unwrap(), all + 6);
            c.said = plain.said;
            plain.fetch(all, 8 << 20).unwrap();
            c.fetch(all, 8 << 20).unwrap();
            let answer = c.answer().unwrap();
            assert!(answer == plain.answer().unwrap());
            assert_eq!(count(&answer, all, size), 7);
            all += 7;
        }
    }
}

#[test]
fn one_byte_after_the_other() {
    let server = Server::new("bytes", |_| {});
    for (i, version) in [&TLS13, &TLS12].into_iter().enumerate() {
        let mut c = server.connect(&server.config(ALL, version, None), 1);
        let first = 2 * i as i64;
        assert_eq!((c.store(first, 20_000).unwrap(), c.store(first + 1, 100).unwrap()), (first, first + 1));
        c.fetch(first, 1 << 20).unwrap();
        assert_eq!(count(&c.answer().unwrap(), first, |n| if n % 2 == 0 { 20_000 } else { 100 }), 2);
    }
}

/// The system has to read the files from the disk again, as if other programs had needed its memory.
fn forget(folder: &Path) {
    for entry in fs::read_dir(folder).unwrap().flatten() {
        if entry.path().is_dir() {
            forget(&entry.path());
            continue;
        }
        // The server may have removed it in the meantime.
        let Ok(file) = fs::File::open(entry.path()) else { continue };
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            file.sync_data().unwrap();
            // SAFETY: a plain system call on an open file. It is only advice.
            unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        }
        let _ = file;
    }
}

/// The server gets old records from the disk, and most of them wait for a client that is slow to read. In the meantime that client wants new keys
/// again and again, and what is sealed already still has the ones from before.
#[test]
fn old_records_and_new_keys() {
    const SIZE: usize = 48_000;
    const END: i64 = 800;
    let server = Server::new("old", |o| {
        (o.settings.chunk, o.settings.cache) = (8 << 20, 1 << 20);
    });
    let mut c = server.client();
    for n in 0..END {
        c.produce(&records(n, SIZE)).unwrap();
        if n % 10 == 0 {
            c.stream.conn.refresh_traffic_keys().unwrap();
        }
        if n >= 5 {
            assert_eq!(c.stored().unwrap(), n - 5);
        }
    }
    (0..5).for_each(|_| assert!(c.stored().unwrap() < END));
    thread::scope(|s| {
        for reader in 0..12 {
            let server = &server;
            s.spawn(move || {
                let version = if reader % 4 == 3 { &TLS12 } else { &TLS13 };
                let mut c = server.connect(&server.config(ALL, version, None), usize::MAX);
                let all: Vec<i64> = (reader * 5..END).step_by(20).collect();
                // Some have many requests on their way, and most answers to them have to wait in the server.
                let window = if reader % 2 == 0 { 1 } else { 24 };
                let is_right = |c: &mut Client<Secure>, first| {
                    let n = count(&c.answer().unwrap(), first, |_| SIZE);
                    // It may end earlier, where a long piece ends.
                    assert!(n >= 20 || n > 0 && first > END - 100, "{first}: {n}");
                };
                for (i, first) in all.iter().enumerate() {
                    if i % 5 == 0 && reader < 4 {
                        forget(&server.folder.join("data"));
                    }
                    c.fetch(*first, 1 << 20).unwrap();
                    if version.version == TLS13.version {
                        thread::sleep(Duration::from_micros(100 * (i as u64 % 8)));
                        c.stream.conn.refresh_traffic_keys().unwrap();
                        c.stream.flush().unwrap();
                    }
                    if i >= window {
                        is_right(&mut c, all[i - window]);
                    }
                }
                all[all.len() - window..].iter().for_each(|first| is_right(&mut c, *first));
            });
        }
    });
}

/// Reads until the server hangs up. Returns how many bytes came before that.
fn end(mut s: &TcpStream) -> usize {
    s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    let (mut b, mut all) = ([0; 1000], 0);
    loop {
        match s.read(&mut b) {
            Ok(0) => return all,
            Ok(n) => all += n,
            Err(e) => return if e.kind() == io::ErrorKind::ConnectionReset { all } else { panic!("still open: {e}") },
        }
    }
}

#[test]
fn whoever_makes_no_sense_has_to_go() {
    let server = Server::new("garbage", |_| {});
    let mut c = server.client();
    assert_eq!(c.store(0, 10).unwrap(), 0);
    let hello = server.client().sealed(b"");
    let question = request::ask(&ApiVersionsRequest::default(), 0, 1, "test");
    // The longest message there can be, one byte in each record. That is more than the server keeps.
    let long = [&[22u8, 3, 1, 0, 4, 1, 0, 255, 255][..], &[22, 3, 1, 0, 1, 0].repeat(60_000)].concat();
    let cases = [
        (server.secure, &[255; 100][..]),
        (server.secure, &question[..]),
        (server.secure, &[22, 3, 1, 255, 255][..]),
        (server.secure, &long[..]),
        (server.plain, &hello[..]),
    ];
    for (address, bytes) in cases {
        let mut s = TcpStream::connect(address).unwrap();
        // It may be gone before everything is sent.
        let _ = s.write_all(bytes);
        assert!(end(&s) < 5000);
    }
    // Changed on the way: nothing of it is taken.
    for at in [5, 100, 9_000] {
        let mut c = server.client();
        assert!(c.store(0, 10).is_ok());
        let mut sealed = c.sealed(&request::ask(&ApiVersionsRequest::default(), 0, 2, &"x".repeat(9_000)));
        sealed[at] ^= 1;
        c.stream.sock.write_all(&sealed).unwrap();
        assert!(c.answer().is_err(), "byte {at}");
    }
    // It goes on for the others. What cannot be a request ends the connection, after everything before it is answered, and the client hears that this
    // was all.
    c.produce(&records(4, 10)).unwrap();
    c.stream.write_all(&[255; 8]).unwrap();
    assert_eq!(c.stored().unwrap(), 4);
    assert_eq!(c.stream.read(&mut [0; 1]).unwrap(), 0);
}

#[test]
fn keys_have_to_be_there_in_time() {
    let limit = Duration::from_millis(1500);
    let server = Server::new("limit", |o| o.tls.as_mut().unwrap().patience = limit);
    let hello = server.client().sealed(b"");
    let (mut ready, began) = (server.client(), Instant::now());
    assert_eq!(ready.store(0, 10).unwrap(), 0);
    let mut late: Vec<_> = (0..3).map(|_| TcpStream::connect(server.secure).unwrap()).collect();
    late[1].write_all(&hello[..500]).unwrap();
    for b in &hello {
        // One byte now and then does not buy more time.
        if late[2].write_all(&[*b]).is_err() || began.elapsed() > 4 * limit {
            break;
        }
        thread::sleep(Duration::from_millis(5));
    }
    for s in &late {
        assert_eq!(end(s), 0);
    }
    assert!(began.elapsed() >= limit && began.elapsed() < 4 * limit, "{:?}", began.elapsed());
    // Whoever has them can take its time.
    assert_eq!(ready.store(1, 10).unwrap(), 1);
}

#[test]
fn clients_show_who_they_are() {
    let server = Server::new("clients", |o| {
        let tls = o.tls.as_mut().unwrap();
        tls.client_ca = Some(tls.cert.with_file_name("ca"));
    });
    for (i, version) in [&TLS13, &TLS12].into_iter().enumerate() {
        let store = |own| server.connect(&server.config(ALL, version, own), usize::MAX).store(0, 10);
        for own in [None, Some(signed(&signer()))] {
            let error = store(own).unwrap_err();
            assert_ne!(error.kind(), io::ErrorKind::WouldBlock, "nobody says no");
        }
        assert_eq!(store(Some(signed(&server.signer))).unwrap(), i as i64);
    }
}

#[test]
fn a_new_certificate_is_used_at_once() {
    let server = Server::new("renewed", |_| {});
    let shown = |c: &Client<Secure>| c.stream.conn.peer_certificates().unwrap()[0].clone();
    let mut old = server.client();
    assert_eq!(old.store(0, 10).unwrap(), 0);
    let new = signed(&server.signer);
    certify(&server.folder, &new);
    let (mut n, began) = (1, Instant::now());
    let mut next = || {
        let mut c = server.client();
        assert_eq!(c.store(n, 10).unwrap(), n);
        n += 1;
        shown(&c)
    };
    let expected = CertificateDer::from_pem_slice(new.0.as_bytes()).unwrap();
    while next() != expected {
        assert!(began.elapsed() < Duration::from_secs(10));
    }
    // One that cannot be used changes nothing, and neither does a key that belongs to another one.
    for broken in [("nothing".into(), new.1.clone()), (new.0.clone(), signed(&server.signer).1)] {
        certify(&server.folder, &broken);
        thread::sleep(Duration::from_millis(300));
        assert_eq!(next(), expected);
    }
    // Whoever was there before goes on.
    assert_eq!(old.store(n, 10).unwrap(), n);
    assert_ne!(shown(&old), expected);
}

/// What is not complete does not count as work. If it did, these clients would use up the room for requests, the server would read from nobody, and
/// so nobody could complete anything.
#[test]
fn half_a_record_holds_up_nobody() {
    const LATE: i64 = 200;
    let server = Server::new("half", |o| o.memory = 1 << 20);
    let mut late: Vec<_> = (0..LATE).map(|_| server.client()).collect();
    let mut last = Vec::new();
    for (n, c) in late.iter_mut().enumerate() {
        assert_eq!(c.store(n as i64, 10).unwrap(), n as i64);
        // A request that is complete and one more, both in one record.
        let question = |name: &str| request::ask(&ApiVersionsRequest::default(), 0, 7, name);
        let sealed = c.sealed(&[question("a"), question(&"x".repeat(16_000))].concat());
        let (rest, all) = sealed.split_last().unwrap();
        c.stream.sock.write_all(all).unwrap();
        last.push(*rest);
    }
    let mut other = [server.client(), server.client()];
    for n in 0..100 {
        assert_eq!(other[n as usize % 2].store(n, 100_000).unwrap(), LATE + n);
    }
    let mut plain = server.plain();
    assert_eq!(plain.store(0, 10).unwrap(), LATE + 100);
    for (c, last) in late.iter_mut().zip(last) {
        c.stream.sock.write_all(&[last]).unwrap();
        assert!(c.answer().unwrap() == c.answer().unwrap());
    }
}

/// The last request and the end of the connection can arrive together, also in an encrypted one.
#[test]
fn whoever_goes_at_once_is_gone() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let metrics = listener.local_addr().unwrap();
    let server = Server::new("gone", |o| o.metrics = Some(listener));
    let mut all: Vec<_> = (0..100).map(|_| server.client()).collect();
    for c in &mut all {
        c.ask(&MetadataRequest::default(), 4).unwrap();
        c.answer().unwrap();
    }
    all.into_iter().for_each(|mut c| c.ask(&MetadataRequest::default(), 4).unwrap());
    let begin = Instant::now();
    loop {
        let (mut stream, mut text) = (TcpStream::connect(metrics).unwrap(), String::new());
        stream.write_all(b"GET /metrics HTTP/1.1\r\nHost: here\r\n\r\n").unwrap();
        stream.read_to_string(&mut text).unwrap();
        let left = text.lines().find(|l| l.starts_with("velocior_connections ")).unwrap();
        if left.ends_with(" 0") {
            break;
        }
        assert!(begin.elapsed() < Duration::from_secs(10), "all clients are gone: {left}");
    }
}
