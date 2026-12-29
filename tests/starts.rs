//! What a start makes of the files that earlier runs have left.
mod broker;

use std::{
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    thread,
    time::Duration,
};
use velocior::{
    core::{
        Now, Settings,
        configs::{OF_SERVER, TOPIC},
        group_settings::{OF_GROUP, options as group_options},
    },
    server::{
        files::{self, Files},
        open,
    },
};

fn folder(name: &str) -> PathBuf {
    let data = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = fs::remove_dir_all(&data);
    fs::create_dir_all(&data).unwrap();
    data
}

/// The number of the chunk in which a new run begins.
fn run(data: &Path, number: u64, durable: bool, chunk: u64) -> u64 {
    let settings = Settings { run: number, durable, chunk, ..Default::default() };
    let now = Now { wall: 1_700_000_000_000, steady: 1 };
    open(Arc::new(files::System::default()), data, settings, now).unwrap().journal.chunk()
}

#[test]
fn the_options_do_not_say_where_the_journal_ends() {
    let data = folder("empty");
    assert_eq!(run(&data, 1, false, 1 << 20), 1);
    // The power went, and took with it what was in the second one.
    fs::write(data.join("log/00000000000000000002.chunk"), vec![0; 300 << 10]).unwrap();
    assert_eq!(run(&data, 2, false, 1 << 20), 2);
    // If a start could miss one of them, the next run would begin there again, and what is in it would be gone.
    assert_eq!((run(&data, 3, true, 128 << 10), run(&data, 4, false, 256 << 10)), (3, 4));
}

/// Files with names that this version does not know are not nothing: they are all records of an older one.
#[test]
fn a_folder_in_an_older_format_is_refused_and_stays_as_it_is() {
    let (data, file) = (folder("older"), "log/00000000000000000001-0.chunk");
    fs::create_dir_all(data.join("log")).unwrap();
    fs::write(data.join(file), b"records").unwrap();
    let now = Now { wall: 1_700_000_000_000, steady: 1 };
    let error = open(Arc::new(files::System::default()), &data, Settings::default(), now).err().unwrap().to_string();
    assert!(error.contains("an older version wrote it") && error.contains("--follow"), "{error}");
    let there: Vec<_> = fs::read_dir(data.join("log")).unwrap().map(|e| e.unwrap().path()).collect();
    assert_eq!((there, fs::read(data.join(file)).unwrap()), (vec![data.join(file)], b"records".to_vec()));
    // Nothing else in this folder is ours, so it does not matter.
    fs::rename(data.join(file), data.join("log/notes.txt")).unwrap();
    assert_eq!(run(&data, 1, true, 1 << 20), 1);
}

/// A write that a killed server has left with the system keeps its file open.
#[cfg(target_os = "linux")]
#[test]
fn a_start_waits_for_whoever_still_writes() {
    let (path, over) = (folder("writes").join("file"), Arc::new(AtomicBool::new(false)));
    let (file, end) = (fs::File::create(&path).unwrap(), over.clone());
    let writer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        end.store(true, SeqCst);
        drop(file);
    });
    files::System::default().settle(&path).unwrap();
    assert!(over.load(SeqCst), "somebody still has it open for writing");
    writer.join().unwrap();
}

/// `docker stop` and systemd ask with a signal. Whoever does not answer is killed after a while, and that looks like a fault.
#[test]
fn a_signal_ends_the_server_and_a_wrong_option_does_not_look_like_a_fault() {
    let server = |options: &[&str]| broker::start(Command::new(env!("CARGO_BIN_EXE_velocior")).args(options));
    let fails = |listen: &str, metrics: &str, data: &Path, why: &str| {
        let options = ["--listen", listen, "--metrics", metrics, "--data", data.to_str().unwrap()];
        let end = Command::new(env!("CARGO_BIN_EXE_velocior")).args(options).output().unwrap();
        let said = String::from_utf8(end.stderr).unwrap();
        assert!(end.status.code() == Some(1) && said.contains(why), "{:?}: {said}", end.status);
    };
    let free = "127.0.0.1:0";
    for signal in [libc::SIGTERM, libc::SIGINT] {
        let data = folder("signal");
        let mut p = server(&["--listen", free, "--data", data.to_str().unwrap()]);
        let mut line = String::new();
        BufReader::new(p.0.stdout.take().unwrap()).read_line(&mut line).unwrap();
        assert!(line.starts_with("Ready on "), "{line}");
        fails(free, free, &data, &format!("another server uses {}", data.display()));
        assert_eq!(unsafe { libc::kill(p.0.id() as i32, signal) }, 0);
        assert_eq!(p.0.wait().unwrap().code(), Some(0));
    }
    let taken = TcpListener::bind(free).unwrap();
    let (address, data) = (taken.local_addr().unwrap().to_string(), folder("taken"));
    fails(&address, free, &data, &format!("cannot listen on {address} for --listen: "));
    fails(free, &address, &data, &format!("cannot listen on {address} for --metrics: "));
    // Root may write everywhere, but nobody can make a folder inside a file.
    fs::write(data.join("file"), "").unwrap();
    let inside = data.join("file/data");
    fails(free, free, &inside, &format!("cannot use the folder {}: ", inside.display()));
    assert_eq!(server(&["--no-such-option"]).0.wait().unwrap().code(), Some(2));
}

/// The TCP handshake succeeds but the source never answers. A signal must still stop the copy, without inviting a switch.
#[test]
fn a_silent_source_cannot_keep_the_server_running() {
    let source = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = source.local_addr().unwrap().to_string();
    let mut command = Command::new(env!("CARGO_BIN_EXE_velocior"));
    command.args(["--listen", "127.0.0.1:0", "--follow", &address, "--threads", "2", "--data"]).arg(folder("silent"));
    let mut p = broker::start(&mut command);
    let mut output = BufReader::new(p.0.stdout.take().unwrap());
    let mut said = String::new();
    output.read_line(&mut said).unwrap();
    assert!(said.starts_with("Ready on "), "{said}");
    assert_eq!(unsafe { libc::kill(p.0.id() as i32, libc::SIGTERM) }, 0);
    let start = std::time::Instant::now();
    while p.0.try_wait().unwrap().is_none() {
        assert!(start.elapsed() < Duration::from_secs(20), "still waiting for the source");
        thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(p.0.wait().unwrap().code(), Some(1));
    output.read_to_string(&mut said).unwrap();
    assert!(
        said.contains("nobody can say whether all records are here")
            && said.contains("Start with --follow again")
            && !said.contains(": all records are here"),
        "{said}"
    );
}

/// `localhost` leads to `::1` first in many clients. What takes them must not shut out those that come over IPv4.
#[test]
fn the_default_address_answers_over_ipv4_and_ipv6() {
    let ask = |ip: &str, port: &str| -> io::Result<[u8; 10]> {
        let mut server = TcpStream::connect(format!("{ip}:{port}"))?;
        // ApiVersions 0 with the number 7, from a client without a name.
        server.write_all(&[0, 0, 0, 10, 0, 18, 0, 0, 0, 0, 0, 7, 255, 255])?;
        let mut begin = [0; 10];
        server.read_exact(&mut begin)?;
        Ok(begin)
    };
    let mut cases = vec![("0.0.0.0:0", vec!["127.0.0.1"])];
    match TcpListener::bind("[::1]:0") {
        Ok(_) => cases.push(("[::]:0", vec!["127.0.0.1", "[::1]"])),
        Err(e) => eprintln!("This machine has no ::1 ({e}), so only IPv4 is tested."),
    }
    for (listen, ips) in cases {
        let data = folder("addresses");
        let options = ["--listen", listen, "--data", data.to_str().unwrap()];
        let mut p = broker::start(Command::new(env!("CARGO_BIN_EXE_velocior")).args(options));
        let mut line = String::new();
        BufReader::new(p.0.stdout.take().unwrap()).read_line(&mut line).unwrap();
        let port = line.split(' ').nth(2).and_then(|address| address.rsplit(':').next()).unwrap_or_default();
        let replies: Vec<_> = ips.iter().map(|ip| ask(ip, port)).collect();
        drop(p);
        for (ip, reply) in ips.iter().zip(replies) {
            // The same number, and no error.
            assert_eq!(reply.unwrap()[4..], [0, 0, 0, 7, 0, 0], "{ip} on {listen}: {line}");
        }
    }
}

/// Whoever adds an option or a setting also says what it does, in a row of its own or together with others.
#[test]
fn every_option_and_setting_is_documented() {
    let text = fs::read_to_string("docs/CONFIGURATION.md").unwrap();
    let first_cells = text.lines().filter_map(|l| l.strip_prefix("| `")?.split(" | ").next());
    let documented: Vec<&str> = first_cells.flat_map(|cell| cell.split([' ', ',', '`'])).collect();
    let help = Command::new(env!("CARGO_BIN_EXE_velocior")).arg("--help").output().unwrap().stdout;
    let help = String::from_utf8(help).unwrap();
    let options = help.split([' ', ',', '\n']).filter(|word| word.starts_with("--"));
    let settings = TOPIC.iter().chain(group_options(OF_SERVER)).chain(group_options(OF_GROUP));
    let missing: Vec<&str> =
        options.chain(settings.map(|k| k.name)).filter(|name| !documented.contains(name)).collect();
    assert!(missing.is_empty(), "docs/CONFIGURATION.md has no row for {missing:?}");
}
