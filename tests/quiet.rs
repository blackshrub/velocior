//! What a server uses while nobody asks. A test program of its own, because it measures the whole process.
use aws_lc_rs::{digest, hmac, pbkdf2};
use std::{
    fs,
    io::{self, Read, Write},
    mem,
    net::{SocketAddr, TcpStream},
    path::Path,
    thread,
    time::Duration,
};
use velocior::{
    core::Settings,
    front::{
        scram::{Mechanism, from_base64, to_base64},
        users::new_line,
    },
    protocol::{messages::SaslHandshakeRequest, request},
    server::{Options, UserFile, start},
};

fn connect(server: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(server).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    stream
}

/// Sends a frame and returns the one that answers it.
fn say(stream: &mut TcpStream, frame: &[u8]) -> io::Result<Vec<u8>> {
    stream.write_all(frame)?;
    let mut len = [0; 4];
    stream.read_exact(&mut len)?;
    let mut b = vec![0; u32::from_be_bytes(len) as usize];
    stream.read_exact(&mut b)?;
    Ok(b)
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

/// A client that has signed in, if it was fast enough for this server.
fn sign_in(server: SocketAddr) -> io::Result<TcpStream> {
    let mut stream = connect(server);
    // After version 0 of this request the messages of the mechanism have no header, only their length.
    let choice = SaslHandshakeRequest { mechanism: Mechanism::Sha256.name() };
    assert_eq!(say(&mut stream, &request::ask(&choice, 0, 1, "test"))?[4..6], [0, 0]);
    let frame = |words: &str| [&(words.len() as i32).to_be_bytes()[..], words.as_bytes()].concat();
    let bare = "n=anna,r=abcdefgh";
    let challenge = String::from_utf8(say(&mut stream, &frame(&format!("n,,{bare}")))?).unwrap();
    let (last, welcome) = proof(Mechanism::Sha256, "right", bare, &challenge);
    assert_eq!(say(&mut stream, &frame(&last))?, welcome.as_bytes());
    Ok(stream)
}

/// The processor time of this process until now, and how often one of its threads went to sleep.
fn used() -> (Duration, libc::c_long) {
    // SAFETY: the struct has only numbers in it, and the kernel fills it in.
    let r = unsafe {
        let mut r: libc::rusage = mem::zeroed();
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &mut r), 0);
        r
    };
    let time = |t: libc::timeval| Duration::from_secs(t.tv_sec as u64) + Duration::from_micros(t.tv_usec as u64);
    (time(r.ru_utime) + time(r.ru_stime), r.ru_nvcsw)
}

/// The network thread sleeps until the next client has taken too long to sign in. If that time were over, left behind
/// by a client that has signed in or is gone, the thread would never sleep again, and no answer would show it.
#[test]
fn a_server_sleeps_when_nobody_asks() {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join("quiet");
    let _ = fs::remove_dir_all(&folder);
    fs::create_dir_all(&folder).unwrap();
    let path = folder.join("users");
    fs::write(&path, new_line("anna", Mechanism::Sha256, "right")).unwrap();
    // Nobody looks at the file again during the test, because that wakes the process as well.
    let users = Some(UserFile { path, look: Duration::from_secs(3600), patience: Duration::from_millis(300) });
    let settings = Settings { durable: false, ..Default::default() };
    let (listen, data) = (([127, 0, 0, 1], 0).into(), folder.join("data"));
    let (server, _) =
        start(Options { listen, tls: None, users, data, threads: 1, memory: 64 << 20, settings, metrics: None })
            .unwrap();

    // One signs in and stays, one leaves at once, and one says nothing until the server closes its connection.
    // On a busy machine the first of them can take too long as well.
    let _anna = (0..50).find_map(|_| sign_in(server).ok()).expect("nobody could sign in");
    drop(connect(server));
    assert_eq!(connect(server).read_to_end(&mut Vec::new()).unwrap(), 0);
    // Now the time of each of them is over.
    thread::sleep(Duration::from_millis(700));

    // For a second or more after the start the kernel still reads the maps of the file system for the server. So this
    // waits for the first quiet second. With a time that is over there would be none.
    let mut seen = Vec::new();
    let quiet = (0..20).any(|_| {
        let before = used();
        thread::sleep(Duration::from_secs(1));
        let after = used();
        let (work, sleeps) = (after.0 - before.0, after.1 - before.1);
        seen.push((work, sleeps));
        work < Duration::from_millis(100) && sleeps < 100
    });
    assert!(quiet, "the work and the sleeps of each second: {seen:?}");
}
