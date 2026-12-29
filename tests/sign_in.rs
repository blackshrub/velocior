//! Signing in with real sockets: what a server with a users file answers, what it does not answer, and when.
use aws_lc_rs::{digest, hmac, pbkdf2};
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned, crypto::aws_lc_rs::default_provider};
use std::{
    fs,
    io::{ErrorKind, Read, Write},
    net::{SocketAddr, TcpStream},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};
use velocior::{
    core::Settings,
    front::{
        scram::{Mechanism, from_base64, to_base64},
        users::new_line,
    },
    protocol::{messages::*, request, wire::Message},
    server::{Options, Tls, UserFile, start},
};

const BOTH: [&str; 2] = ["SCRAM-SHA-256", "SCRAM-SHA-512"];
/// What an encrypted port offers.
const ALL: [&str; 3] = [BOTH[0], BOTH[1], "PLAIN"];
const WRONG: i16 = 58;
/// The largest frame before the sign-in.
const MOST: usize = 8 << 10;

/// It runs until the test program ends, so its folder stays there until the next time.
fn options(name: &str, users: Option<String>) -> Options {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join("sign-in").join(name);
    let _ = fs::remove_dir_all(&folder);
    fs::create_dir_all(&folder).unwrap();
    let users = users.map(|text| {
        let path = folder.join("users");
        fs::write(&path, text).unwrap();
        UserFile { path, look: Duration::from_millis(20), patience: Duration::from_secs(30) }
    });
    let settings = Settings { durable: false, ..Default::default() };
    let listen = ([127, 0, 0, 1], 0).into();
    // One thread for all connections: whoever kept it waiting would hold up the others.
    Options {
        listen,
        tls: None,
        users,
        data: folder.join("data"),
        threads: 1,
        memory: 64 << 20,
        settings,
        metrics: None,
    }
}

/// Anna can use both mechanisms, bo only the second one.
fn users() -> String {
    let all =
        [("anna", Mechanism::Sha256, "right"), ("anna", Mechanism::Sha512, "right"), ("bo", Mechanism::Sha512, "no")];
    all.map(|(name, m, password)| new_line(name, m, password).trim_end().to_string() + "\n").concat()
}

fn server(name: &str) -> (SocketAddr, PathBuf) {
    let options = options(name, Some(users()));
    let data = options.data.clone();
    (start(options).unwrap().0, data)
}

/// A server with an encrypted port beside the open one.
struct Secure {
    open: SocketAddr,
    secure: SocketAddr,
    config: Arc<ClientConfig>,
}

impl Secure {
    fn new(name: &str) -> Secure {
        let mut options = options(name, Some(users()));
        let own = rcgen::generate_simple_self_signed(["localhost".to_string()]).unwrap();
        let (cert, key) = (options.data.with_file_name("cert"), options.data.with_file_name("key"));
        fs::write(&cert, own.cert.pem()).unwrap();
        fs::write(&key, own.signing_key.serialize_pem()).unwrap();
        options.tls = Some(Tls {
            listen: options.listen,
            cert,
            key,
            client_ca: None,
            patience: Duration::from_secs(10),
            look: Duration::from_secs(60),
        });
        let mut roots = RootCertStore::empty();
        roots.add(own.cert.der().clone()).unwrap();
        let config = ClientConfig::builder_with_provider(Arc::new(default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let (open, secure) = start(options).unwrap();
        Secure { open, secure: secure.unwrap(), config: Arc::new(config) }
    }

    fn client(&self, version: i16) -> Client {
        let session = ClientConnection::new(self.config.clone(), "localhost".try_into().unwrap()).unwrap();
        Client::over(StreamOwned::new(session, connect(self.secure)), &ALL, version)
    }
}

/// What a client says last if it has this password, and what only a server that knows its keys can say then.
fn proof(mechanism: Mechanism, password: &str, bare: &str, challenge: &str) -> (String, String) {
    let (slow, mac, hash) = match mechanism {
        Mechanism::Sha256 => (pbkdf2::PBKDF2_HMAC_SHA256, hmac::HMAC_SHA256, &digest::SHA256),
        Mechanism::Sha512 => (pbkdf2::PBKDF2_HMAC_SHA512, hmac::HMAC_SHA512, &digest::SHA512),
    };
    let field = |key| challenge.split(',').find_map(|f| f.strip_prefix(key)).unwrap();
    let mut salted = vec![0; hash.output_len()];
    let salt = from_base64(field("s=")).unwrap();
    pbkdf2::derive(slow, field("i=").parse().unwrap(), &salt, password.as_bytes(), &mut salted);
    let sign = |key: &[u8], text: &str| hmac::sign(&hmac::Key::new(mac, key), text.as_bytes()).as_ref().to_vec();
    let client = sign(&salted, "Client Key");
    let last = format!("c=biws,r={}", field("r="));
    let all = format!("{bare},{challenge},{last}");
    let signature = sign(digest::digest(hash, &client).as_ref(), &all);
    let proof: Vec<u8> = client.iter().zip(signature).map(|(a, b)| a ^ b).collect();
    let server = sign(&sign(&salted, "Server Key"), &all);
    (format!("{last},p={}", to_base64(&proof)), format!("v={}", to_base64(&server)))
}

trait Wire: Read + Write {}
impl<S: Read + Write> Wire for S {}

fn connect(server: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(server).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    stream
}

struct Client {
    stream: Box<dyn Wire>,
    offered: &'static [&'static str],
    /// Of the request with which it chooses a mechanism. After version 0 the messages have no header.
    version: i16,
    said: i32,
    heard: i32,
}

impl Client {
    fn new(server: SocketAddr) -> Client {
        Client::over(connect(server), &BOTH, 1)
    }

    fn over(stream: impl Wire + 'static, offered: &'static [&'static str], version: i16) -> Client {
        Client { stream: Box::new(stream), offered, version, said: 0, heard: 0 }
    }

    fn frame<'a>(&mut self, message: &impl Message<'a>, version: i16) -> Vec<u8> {
        self.said += 1;
        request::ask(message, version, self.said, "test")
    }

    fn ask<'a>(&mut self, message: &impl Message<'a>, version: i16) {
        let frame = self.frame(message, version);
        self.stream.write_all(&frame).unwrap();
    }

    /// The next frame, or nothing if the connection has ended.
    fn hear(&mut self) -> Option<Vec<u8>> {
        let mut len = [0; 4];
        match self.stream.read_exact(&mut len) {
            Err(e) if matches!(e.kind(), ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset) => return None,
            read => read.unwrap(),
        }
        let mut b = vec![0; u32::from_be_bytes(len) as usize];
        self.stream.read_exact(&mut b).unwrap();
        Some(b)
    }

    /// The next answer without its header, or nothing if the connection has ended. Answers come in the order of the requests.
    fn answer(&mut self) -> Option<Vec<u8>> {
        let mut b = self.hear()?;
        self.heard += 1;
        assert_eq!(b[..4], self.heard.to_be_bytes());
        Some(b.split_off(4))
    }

    fn choose(&mut self, mechanism: &str) -> Vec<u8> {
        self.ask(&SaslHandshakeRequest { mechanism }, self.version);
        self.answer().unwrap()
    }

    /// Sends a message of the mechanism. Returns the error and the words of the answer, or nothing if the connection has ended.
    fn say(&mut self, message: &str) -> Option<(i16, String)> {
        if self.version > 0 {
            self.ask(&SaslAuthenticateRequest { auth_bytes: message.as_bytes() }, 1);
            return self.answer().map(|b| outcome(&b));
        }
        self.stream.write_all(&[&(message.len() as i32).to_be_bytes()[..], message.as_bytes()].concat()).unwrap();
        self.hear().map(|b| (0, String::from_utf8(b).unwrap()))
    }

    /// Goes as far as the last message and returns it, with the answer that a real server gives to it.
    fn begin(&mut self, mechanism: Mechanism, name: &str, password: &str) -> (String, String) {
        assert_eq!(self.choose(mechanism.name()), offer(0, self.offered));
        let bare = format!("n={name},r=abcdefgh");
        let (error, challenge) = self.say(&format!("n,,{bare}")).unwrap();
        assert_eq!(error, 0);
        proof(mechanism, password, &bare, &challenge)
    }

    fn sign_in(&mut self) {
        let (last, welcome) = self.begin(Mechanism::Sha256, "anna", "right");
        assert_eq!(self.say(&last), Some((0, welcome)));
    }

    /// Asks for something and reads the answer.
    fn get<'a, 'b, M: Message<'a>>(&mut self, message: &impl Message<'b>, version: i16, bytes: &'a mut Vec<u8>) -> M {
        self.ask(message, version);
        self.heard += 1;
        *bytes = self.hear().unwrap();
        request::hear(bytes, version).unwrap().1
    }

    /// Something that has nothing to do with the sign-in.
    fn list(&mut self) -> Vec<u8> {
        self.frame(&MetadataRequest::default(), 4)
    }
}

/// The answer to SaslHandshake.
fn offer(error: i16, names: &[&str]) -> Vec<u8> {
    let mut b = [&error.to_be_bytes()[..], &(names.len() as i32).to_be_bytes()].concat();
    names.iter().for_each(|n| b.extend([&(n.len() as i16).to_be_bytes(), n.as_bytes()].concat()));
    b
}

/// The error in the answer to SaslAuthenticate, and what the mechanism says. Around that are a message for people and the end of the session.
fn outcome(b: &[u8]) -> (i16, String) {
    let message = i16::from_be_bytes([b[2], b[3]]).max(0) as usize;
    let words = b[4 + message + 4..b.len() - 8].to_vec();
    (i16::from_be_bytes([b[0], b[1]]), String::from_utf8(words).unwrap())
}

#[test]
fn right_password() {
    let (server, data) = server("right");
    for mechanism in Mechanism::ALL {
        let mut c = Client::new(server);
        c.ask(&ApiVersionsRequest::default(), 0);
        assert_eq!(c.answer().unwrap()[..2], [0, 0]);
        // It can choose again if the server does not have the first one.
        assert_eq!(c.choose("GSSAPI"), offer(33, &BOTH));
        let (last, welcome) = c.begin(mechanism, "anna", "right");
        c.ask(&SaslAuthenticateRequest { auth_bytes: last.as_bytes() }, 1);
        assert_eq!(outcome(&c.answer().unwrap()), (0, welcome));
        let list = c.list();
        c.stream.write_all(&list).unwrap();
        assert!(c.answer().is_some());
        // It has a name already.
        assert_eq!(c.choose(BOTH[0]), offer(34, &[]));
    }
    let secret = fs::metadata(data.join("secret")).unwrap();
    assert_eq!(secret.len(), 32);
    #[cfg(unix)]
    assert_eq!(std::os::unix::fs::PermissionsExt::mode(&secret.permissions()) & 0o777, 0o600);
}

/// What `velocior user` prints goes into the file of users as it is.
#[test]
fn a_user_made_by_the_command() {
    let line = |mechanism: Mechanism| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_velocior"));
        command.args(["user", "carl", "--mechanism", mechanism.name()]);
        let mut child = command.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        child.stdin.take().unwrap().write_all("Essig & Öl\n".as_bytes()).unwrap();
        String::from_utf8(child.wait_with_output().unwrap().stdout).unwrap()
    };
    let (server, _) = start(options("command", Some(Mechanism::ALL.map(line).concat()))).unwrap();
    for mechanism in Mechanism::ALL {
        let mut c = Client::new(server);
        let (last, welcome) = c.begin(mechanism, "carl", "Essig & Öl");
        assert_eq!(c.say(&last), Some((0, welcome)));
    }
}

#[test]
fn wrong_password_and_unknown_name() {
    let (server, _) = server("wrong");
    let mut answers = Vec::new();
    for (mechanism, name) in Mechanism::ALL.into_iter().flat_map(|m| [(m, "anna"), (m, "nobody")]) {
        let mut c = Client::new(server);
        let (last, _) = c.begin(mechanism, name, "wrong");
        let begin = Instant::now();
        c.ask(&SaslAuthenticateRequest { auth_bytes: last.as_bytes() }, 1);
        let answer = c.answer().unwrap();
        assert!(begin.elapsed() >= Duration::from_millis(95), "{name}: {:?}", begin.elapsed());
        assert_eq!(outcome(&answer), (WRONG, String::new()));
        assert_eq!(c.answer(), None);
        answers.push(answer);
    }
    assert!(answers.iter().all(|a| *a == answers[0]));
}

/// All of them wait at the same time, on one thread.
#[test]
fn nobody_holds_up_the_others() {
    let (server, _) = server("many");
    let mut all: Vec<_> = (0..40).map(|_| Client::new(server)).collect();
    let last: Vec<_> = all.iter_mut().map(|c| c.begin(Mechanism::Sha256, "anna", "wrong").0).collect();
    let begin = Instant::now();
    for (c, last) in all.iter_mut().zip(&last) {
        c.ask(&SaslAuthenticateRequest { auth_bytes: last.as_bytes() }, 1);
    }
    Client::new(server).sign_in();
    for c in &mut all {
        assert_eq!(outcome(&c.answer().unwrap()).0, WRONG);
        assert_eq!(c.answer(), None);
    }
    // One after the other would take four seconds. Much else can go on in the machine.
    assert!(begin.elapsed() < Duration::from_secs(3), "{:?}", begin.elapsed());
}

#[test]
fn nothing_else_before_the_sign_in() {
    let (server, _) = server("before");
    let mut c = Client::new(server);
    c.ask(&MetadataRequest::default(), 4);
    assert_eq!(c.answer(), None);
    // Also in the middle of it.
    let mut c = Client::new(server);
    c.begin(Mechanism::Sha256, "anna", "right");
    c.ask(&ProduceRequest::default(), 7);
    assert_eq!(c.answer(), None);
    // The sign-in begins with the mechanism.
    let mut c = Client::new(server);
    c.ask(&SaslAuthenticateRequest { auth_bytes: b"n,,n=anna,r=abcdefgh" }, 1);
    assert_eq!(outcome(&c.answer().unwrap()).0, 34);
    assert_eq!(c.answer(), None);
}

#[test]
fn large_frames() {
    let (server, _) = server("large");
    let mut c = Client::new(server);
    let around = request::ask(&SaslHandshakeRequest { mechanism: "" }, 1, 1, "test").len() - 4;
    let fits = "x".repeat(MOST - around);
    assert_eq!(c.choose(&fits), offer(33, &BOTH));
    // The length alone is enough. Nothing of the request has come yet.
    c.stream.write_all(&(MOST as i32 + 1).to_be_bytes()).unwrap();
    assert_eq!(c.answer(), None);
    let mut c = Client::new(server);
    c.sign_in();
    assert_eq!(c.choose(&"x".repeat(4 * MOST)), offer(34, &[]));
}

#[test]
fn what_comes_behind_waits_for_the_outcome() {
    let (server, _) = server("behind");
    for password in ["right", "wrong"] {
        let mut c = Client::new(server);
        let (last, _) = c.begin(Mechanism::Sha512, "anna", password);
        let mut both = c.frame(&SaslAuthenticateRequest { auth_bytes: last.as_bytes() }, 1);
        both.extend(c.list());
        c.stream.write_all(&both).unwrap();
        let right = password == "right";
        assert_eq!(outcome(&c.answer().unwrap()).0, if right { 0 } else { WRONG });
        assert_eq!(c.answer().is_some(), right);
    }
}

/// The way of clients that are older than SaslAuthenticate.
#[test]
fn messages_without_a_header() {
    let server = Secure::new("bare");
    let open = || Client::over(connect(server.open), &BOTH, 0);
    for mut c in [open(), server.client(0)] {
        c.sign_in();
        c.ask(&MetadataRequest::default(), 4);
        assert!(c.answer().is_some());
    }
    // Whoever fails hears nothing.
    let mut c = open();
    let (last, _) = c.begin(Mechanism::Sha512, "anna", "wrong");
    assert_eq!(c.say(&last), None);
    // Here too the length alone is enough.
    let mut c = open();
    c.choose(BOTH[0]);
    c.stream.write_all(&(MOST as i32 + 1).to_be_bytes()).unwrap();
    assert_eq!(c.hear(), None);
}

#[test]
fn passwords_as_they_are() {
    let server = Secure::new("plain");
    for version in [0, 1] {
        // Not where others can read them.
        assert_eq!(Client::over(connect(server.open), &BOTH, version).choose("PLAIN"), offer(33, &BOTH));
        let choose = || {
            let mut c = server.client(version);
            assert_eq!(c.choose("PLAIN"), offer(0, &ALL));
            c
        };
        for right in ["\0anna\0right", "anna\0anna\0right", "\0bo\0no"] {
            let mut c = choose();
            assert_eq!(c.say(right), Some((0, String::new())), "{right:?}");
            c.ask(&MetadataRequest::default(), 4);
            assert!(c.answer().is_some());
        }
        for wrong in ["\0anna\0wrong", "\0nobody\0right", "bo\0anna\0right", "anna\0right"] {
            let mut c = choose();
            let begin = Instant::now();
            assert_eq!(c.say(wrong), (version > 0).then(|| (WRONG, String::new())), "{wrong:?}");
            assert!(begin.elapsed() >= Duration::from_millis(95), "{wrong:?}: {:?}", begin.elapsed());
            assert_eq!(c.hear(), None);
        }
    }
}

#[test]
fn without_users_nobody_signs_in() {
    let mut c = Client::new(start(options("without", None)).unwrap().0);
    assert_eq!(c.choose(BOTH[0]), offer(34, &[]));
    c.ask(&MetadataRequest::default(), 4);
    assert!(c.answer().is_some());
    // Where nobody is an administrator there are no rules.
    let any = DescribeAclsRequest { resource_type_filter: 1, operation: 1, permission_type: 1, ..Default::default() };
    assert_eq!(c.get::<DescribeAclsResponse<'_>>(&any, 2, &mut Vec::new()).error_code, 54);
}

/// An administrator says what the others may do. That counts at once, also for those who have signed in before.
/// A server with access rules, on which only bo may do anything: the file with its users, anna and bo.
fn with_rules(name: &str) -> (PathBuf, Client, Client) {
    let mut options = options(name, Some(users() + "anna:ROLE:readers\n"));
    options.settings.admins = vec!["bo".into()];
    let file = options.users.as_ref().unwrap().path.clone();
    let server = start(options).unwrap().0;
    let (mut anna, mut bo) = (Client::new(server), Client::new(server));
    anna.sign_in();
    let (last, _) = bo.begin(Mechanism::Sha512, "bo", "no");
    assert_eq!(bo.say(&last).unwrap().0, 0);
    (file, anna, bo)
}

/// A new rule: from this computer the user may do this to the resource, a kind and a name.
fn allow(admin: &mut Client, principal: &str, resource: (i8, &str), operation: i8) {
    let rule = create_acls_request::AclCreation {
        resource_type: resource.0,
        resource_name: resource.1,
        resource_pattern_type: 3,
        principal,
        host: "127.0.0.1",
        operation,
        permission_type: 3,
    };
    let rule = CreateAclsRequest { creations: vec![rule] };
    assert_eq!(admin.get::<CreateAclsResponse<'_>>(&rule, 2, &mut Vec::new()).results[0].error_code, 0);
}

#[test]
fn access_rules() {
    let (file, mut anna, mut bo) = with_rules("rules");
    let mut b = Vec::new();

    let topic = create_topics_request::CreatableTopic { name: "orders", num_partitions: 1, ..Default::default() };
    let topic = create_topics_request::CreatableTopic { replication_factor: 1, ..topic };
    let create = CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() };
    const NO: i16 = 29;
    assert_eq!(anna.get::<CreateTopicsResponse<'_>>(&create, 5, &mut b).topics[0].error_code, NO);
    assert_eq!(bo.get::<CreateTopicsResponse<'_>>(&create, 5, &mut b).topics[0].error_code, 0);

    let part = fetch_request::FetchPartition { partition_max_bytes: 1000, ..Default::default() };
    let topic = fetch_request::FetchTopic { topic: "orders", partitions: vec![part], ..Default::default() };
    let fetch = FetchRequest { topics: vec![topic], max_bytes: 1000, ..Default::default() };
    // What reading ends with, and which topics there are for her.
    let mut look = |b: &mut Vec<u8>| {
        let error = anna.get::<FetchResponse<'_>>(&fetch, 11, b).responses[0].partitions[0].error_code;
        let all = MetadataRequest { topics: None, ..Default::default() };
        let found: MetadataResponse<'_> = anna.get(&all, 9, b);
        (error, found.topics.iter().map(|t| t.name.unwrap().to_string()).collect::<Vec<_>>())
    };
    assert_eq!(look(&mut b), (NO, vec![]));
    let mut allow = |principal| allow(&mut bo, principal, (2, "orders"), 3);
    let yes = (0, vec!["orders".to_string()]);
    allow("Role:readers");
    assert_eq!(look(&mut b), yes);
    // She loses the role, but not her connection.
    fs::write(&file, users()).unwrap();
    let begin = Instant::now();
    while look(&mut b) == yes {
        assert!(begin.elapsed() < Duration::from_secs(20), "she still has the role");
    }
    allow("User:anna");
    assert_eq!(look(&mut b), yes);
    let any = delete_acls_request::DeleteAclsFilter {
        resource_type_filter: 1,
        resource_name_filter: None,
        pattern_type_filter: 1,
        principal_filter: None,
        host_filter: None,
        operation: 1,
        permission_type: 1,
    };
    let gone = DeleteAclsRequest { filters: vec![any] };
    assert_eq!(bo.get::<DeleteAclsResponse<'_>>(&gone, 2, &mut b).filter_results[0].matching_acls.len(), 2);
    assert_eq!(look(&mut b), (NO, vec![]));
}

/// What the server says to a producer that asks for a number.
/// Whoever has signed in is limited by that name, whatever the client calls itself. Only an administrator sets limits.
#[test]
fn limits_go_by_the_user() {
    let (_, mut anna, mut bo) = with_rules("limits");
    let mut b = Vec::new();
    let entity = |name| vec![alter_client_quotas_request::EntityData { entity_type: "user", entity_name: name }];
    let op = |rate| alter_client_quotas_request::OpData { key: "request_percentage", value: rate, remove: false };
    let limit = |name, rate| {
        let entries = vec![alter_client_quotas_request::EntryData { entity: entity(name), ops: vec![op(rate)] }];
        AlterClientQuotasRequest { entries, validate_only: false }
    };
    const NO: i16 = 31;
    let all = DescribeClientQuotasRequest::default();
    let mut set = |c: &mut Client, name, rate| {
        c.get::<AlterClientQuotasResponse<'_>>(&limit(name, rate), 1, &mut b).entries[0].error_code
    };
    assert_eq!(set(&mut anna, Some("anna"), 1e9), NO);
    // Everybody else has almost nothing, which does not count for bo.
    assert_eq!(set(&mut bo, Some("bo"), 1e9), 0);
    assert_eq!(set(&mut bo, None, 0.0001), 0);
    assert_eq!(anna.get::<DescribeClientQuotasResponse<'_>>(&all, 1, &mut b).error_code, NO);
    assert_eq!(bo.get::<DescribeClientQuotasResponse<'_>>(&all, 1, &mut b).entries.unwrap().len(), 2);
    let ask = MetadataRequest { topics: None, ..Default::default() };
    assert_eq!(anna.get::<MetadataResponse<'_>>(&ask, 9, &mut b).throttle_time_ms, 1_000);
    assert_eq!(bo.get::<MetadataResponse<'_>>(&ask, 9, &mut b).throttle_time_ms, 0);
}

fn producer(client: &mut Client, transactional_id: Option<&str>) -> (i16, i64) {
    let ask = InitProducerIdRequest { transactional_id, transaction_timeout_ms: 1000, ..Default::default() };
    let mut b = Vec::new();
    let answer: InitProducerIdResponse = client.get(&ask, 4, &mut b);
    (answer.error_code, answer.producer_id)
}

/// `kafka-configs.sh --describe --entity-type users` asks for this after the limits, and shows none of them if there is no answer.
#[test]
fn an_operator_sees_who_may_sign_in() {
    let (_, mut anna, mut bo) = with_rules("users");
    let mut b = Vec::new();
    let mut ask = |c: &mut Client, names: Option<&[&str]>| {
        let users =
            names.map(|n| n.iter().map(|name| describe_user_scram_credentials_request::UserName { name }).collect());
        let r = DescribeUserScramCredentialsRequest { users };
        let r: DescribeUserScramCredentialsResponse<'_> = c.get(&r, 0, &mut b);
        let one = |u: &describe_user_scram_credentials_response::DescribeUserScramCredentialsResult<'_>| {
            assert_eq!(u.error_message.is_some(), u.error_code != 0);
            let how: Vec<_> = u.credential_infos.iter().map(|c| (c.mechanism, c.iterations)).collect();
            (u.user.to_string(), u.error_code, how)
        };
        (r.error_code, r.results.iter().map(one).collect::<Vec<_>>())
    };
    let (error, all) = ask(&mut bo, None);
    assert_eq!((error, all.len()), (0, 2), "{all:?}");
    assert_eq!(ask(&mut bo, Some(&[])).1, all);
    assert!(all.iter().all(|u| u.1 == 0 && !u.2.is_empty()), "{all:?}");
    let (_, some) = ask(&mut bo, Some(&["bo", "anna", "nobody", "bo"]));
    assert_eq!(some.iter().map(|u| (&*u.0, u.1)).collect::<Vec<_>>(), [("bo", 92), ("anna", 0), ("nobody", 91)]);
    assert_eq!(some[1], all[0]);
    assert_eq!(ask(&mut anna, None), (31, Vec::new()));
}

/// Producers in Java ask for a number by default. Whoever may write to a topic gets one, without a rule for the cluster.
#[test]
fn whoever_may_write_gets_a_producer_id() {
    let (_, mut anna, mut bo) = with_rules("producers");
    assert_eq!(producer(&mut anna, None), (31, -1));
    allow(&mut bo, "User:anna", (2, "orders"), 3);
    assert_eq!(producer(&mut anna, None), (31, -1), "she may only read");
    allow(&mut bo, "User:anna", (2, "orders"), 4);
    let (error, id) = producer(&mut anna, None);
    assert!(error == 0 && id >= 0, "error {error}, number {id}");
}

/// A transactional id is a resource of its own, also if a group has the same name.
#[test]
fn a_transaction_is_not_a_group() {
    const NO: i16 = 53;
    let (_, mut anna, mut bo) = with_rules("transactions");
    allow(&mut bo, "User:anna", (3, "pay"), 2);
    assert_eq!(producer(&mut anna, Some("pay")).0, NO, "she may do everything, but to the group");
    allow(&mut bo, "User:anna", (5, "pay"), 4);
    assert_ne!(producer(&mut anna, Some("pay")).0, NO);
    assert_eq!(producer(&mut anna, Some("pay-2")).0, NO);
}

#[test]
fn listing_groups_respects_filters_and_access_rules() {
    use offset_commit_request::*;
    let (_, mut anna, mut bo) = with_rules("list-groups");
    let mut b = Vec::new();
    let topic = create_topics_request::CreatableTopic {
        name: "orders",
        num_partitions: 1,
        replication_factor: 1,
        ..Default::default()
    };
    let create = CreateTopicsRequest { topics: vec![topic], timeout_ms: 1000, ..Default::default() };
    assert_eq!(bo.get::<CreateTopicsResponse<'_>>(&create, 5, &mut b).topics[0].error_code, 0);
    for group_id in ["billing", "accounts"] {
        let partitions = vec![OffsetCommitRequestPartition::default()];
        let topics = vec![OffsetCommitRequestTopic { name: "orders", partitions, ..Default::default() }];
        let commit = OffsetCommitRequest { group_id, topics, ..Default::default() };
        assert_eq!(bo.get::<OffsetCommitResponse<'_>>(&commit, 8, &mut b).topics[0].partitions[0].error_code, 0);
    }
    let mut names = |states_filter, types_filter| {
        let request = ListGroupsRequest { states_filter, types_filter };
        let r: ListGroupsResponse<'_> = anna.get(&request, 5, &mut b);
        assert_eq!(r.error_code, 0);
        r.groups.iter().map(|g| g.group_id.to_string()).collect::<Vec<_>>()
    };
    assert!(names(vec![], vec![]).is_empty());
    allow(&mut bo, "User:anna", (3, "billing"), 8);
    assert_eq!(names(vec!["emPTY"], vec!["classic"]), ["billing"]);
    assert!(names(vec!["Stable"], vec![]).is_empty());
    assert!(names(vec![], vec!["Consumer"]).is_empty());
    allow(&mut bo, "User:anna", (4, "kafka-cluster"), 8);
    assert_eq!(names(vec![], vec![]), ["accounts", "billing"]);
}

/// Whoever may read a topic cannot make a group forget where it is in it, and does not hear which groups there are.
#[test]
fn offsets_go_only_with_a_right_for_the_group() {
    let (_, mut anna, mut bo) = with_rules("offsets");
    let mut delete = || {
        let partitions = vec![offset_delete_request::OffsetDeleteRequestPartition { partition_index: 0 }];
        let topics = vec![offset_delete_request::OffsetDeleteRequestTopic { name: "orders", partitions }];
        let ask = OffsetDeleteRequest { group_id: "billing", topics };
        anna.get::<OffsetDeleteResponse<'_>>(&ask, 0, &mut Vec::new()).error_code
    };
    allow(&mut bo, "User:anna", (2, "orders"), 3);
    allow(&mut bo, "User:anna", (3, "billing"), 3);
    assert_eq!(delete(), 30);
    allow(&mut bo, "User:anna", (3, "billing"), 6);
    assert_eq!(delete(), 69, "there is no such group");
}

/// The file of users can change while the server runs.
#[test]
fn new_users_need_no_restart() {
    let options = options("again", Some(users()));
    let file = options.users.as_ref().unwrap().path.clone();
    let (server, _) = start(options).unwrap();
    let line = |name| new_line(name, Mechanism::Sha512, "right").trim_end().to_string() + "\n";
    let may = |name| {
        let mut c = Client::new(server);
        let (last, _) = c.begin(Mechanism::Sha512, name, "right");
        c.say(&last).unwrap().0 == 0
    };
    let soon = |name| {
        let begin = Instant::now();
        while !may(name) {
            assert!(begin.elapsed() < Duration::from_secs(20), "{name} cannot sign in");
        }
    };
    let mut anna = Client::new(server);
    anna.sign_in();
    assert!(!may("carl"));
    fs::write(&file, line("carl")).unwrap();
    soon("carl");
    assert!(!may("anna"), "she is not in the file any more");
    anna.ask(&MetadataRequest::default(), 4);
    assert!(anna.answer().is_some(), "she has signed in before");
    // Nothing of a broken file counts, and the server goes on looking.
    fs::write(&file, line("dora") + "emil:secret\n").unwrap();
    thread::sleep(Duration::from_millis(500));
    assert!(may("carl") && !may("dora"));
    fs::write(&file, line("dora")).unwrap();
    soon("dora");
    assert!(!may("carl"));
}

/// Whoever does not sign in cannot hold a connection. Whoever has done so may be silent for as long as it likes.
#[test]
fn strangers_have_to_go() {
    let mut options = options("strangers", Some(users()));
    let patience = Duration::from_secs(2);
    options.users.as_mut().unwrap().patience = patience;
    let (server, _) = start(options).unwrap();
    let mut anna = Client::new(server);
    anna.sign_in();
    let begin = Instant::now();
    let (mut silent, mut halfway) = (Client::new(server), Client::new(server));
    halfway.begin(Mechanism::Sha256, "anna", "right");
    assert!(silent.hear().is_none() && halfway.hear().is_none());
    assert!(begin.elapsed() > patience * 9 / 10, "{:?}", begin.elapsed());
    anna.ask(&MetadataRequest::default(), 4);
    assert!(anna.answer().is_some());
}

#[test]
fn a_bad_line_stops_the_start() {
    let text = new_line("anna", Mechanism::Sha256, "right").trim_end().to_string() + "\nbert:secret\n";
    let why = start(options("bad", Some(text))).unwrap_err().to_string();
    assert!(why.contains("line 2") && !why.contains("bert"), "{why}");
}

#[test]
fn the_group_coordinator_publishes_its_topic_only_after_an_authorized_lookup() {
    let (_, mut anna, mut bo) = with_rules("group-topic");
    let mut b = Vec::new();
    let ask = FindCoordinatorRequest { coordinator_keys: vec!["other", "buyers"], ..Default::default() };
    let all = MetadataRequest { topics: None, ..Default::default() };
    let list = |user: &mut Client| {
        let mut bytes = Vec::new();
        let response: MetadataResponse<'_> = user.get(&all, 12, &mut bytes);
        response
            .topics
            .iter()
            .map(|t| (t.name.unwrap().to_owned(), t.is_internal, t.partitions.len()))
            .collect::<Vec<_>>()
    };
    let denied: FindCoordinatorResponse<'_> = anna.get(&ask, 4, &mut b);
    assert!(denied.coordinators.iter().all(|c| c.error_code == 30));
    assert!(list(&mut bo).is_empty());
    allow(&mut bo, "User:anna", (3, "buyers"), 8);
    let reply: FindCoordinatorResponse<'_> = anna.get(&ask, 4, &mut b);
    assert_eq!(reply.coordinators.iter().map(|c| c.error_code).collect::<Vec<_>>(), [30, 0]);
    assert!(list(&mut anna).is_empty());
    let expected = vec![("__consumer_offsets".to_owned(), true, 1)];
    assert_eq!(list(&mut bo), expected);
    allow(&mut bo, "User:anna", (2, "__consumer_offsets"), 8);
    assert_eq!(list(&mut anna), expected);
}
