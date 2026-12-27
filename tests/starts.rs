//! What a start makes of the files that earlier runs have left.
use std::{
    env, fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
    thread,
};
use velocior::{
    buf::{Buf, Bytes},
    core::{Now, Settings, configs::TOPIC},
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
    fs::write(data.join("log/00000000000000000002-0.chunk"), vec![0; 300 << 10]).unwrap();
    assert_eq!(run(&data, 2, false, 1 << 20), 2);
    // If a start could miss one of them, the next run would begin there again, and what is in it would be gone.
    assert_eq!((run(&data, 3, true, 128 << 10), run(&data, 4, false, 256 << 10)), (3, 4));
}

/// The writer below gets this many writes of this length out before it waits for its end.
const WRITES: usize = 48;
const LEN: usize = 128 << 10;
const WRITER: &str = "TEST_FILE_OF_THE_WRITER";

/// Not a test of its own: it is the program that the next test kills.
#[test]
fn a_writer_that_gets_killed() {
    let Some(path) = env::var_os(WRITER) else { return };
    let files = files::System::default();
    let file = files.open(Path::new(&path), true).unwrap();
    file.reserve((WRITES * LEN) as u64, false).unwrap();
    for n in (0..WRITES).take_while(|_| file.keeps()) {
        let mut buf = Buf::new(LEN);
        buf.fill(n as u8 + 1);
        file.clone().send((n * LEN) as u64, Bytes::new(&Arc::new(buf), 0, LEN), false, n as u64).unwrap();
        println!("write {n}");
    }
    println!("write {WRITES}");
    thread::park();
}

/// With `--confirm system` a record counts as soon as the system has the write. So that has to reach the file, whatever happens to the server.
#[cfg(unix)]
#[test]
fn a_write_that_the_system_has_taken_survives_the_program() {
    let (data, files, mut all) = (folder("killed"), files::System::default(), 0);
    for round in 0..12 {
        let path = data.join(round.to_string());
        let mut writer = Command::new(env::current_exe().unwrap())
            .args(["--exact", "a_writer_that_gets_killed", "--nocapture"])
            .env(WRITER, &path)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = BufReader::new(writer.stdout.take().unwrap()).lines().map(Result::unwrap);
        let mut taken = lines.filter_map(|l| l.split_once("write ").map(|n| n.1.parse::<usize>().unwrap()));
        // Usually in the middle of its work.
        let first = taken.find(|n| *n >= round * 4).unwrap();
        writer.kill().unwrap();
        let last = taken.last().unwrap_or(first).min(WRITES - 1);
        writer.wait().unwrap();
        files.settle(&path).unwrap();
        let found = fs::read(&path).unwrap();
        for n in 0..=last {
            assert!(
                found[n * LEN..][..LEN].iter().all(|b| *b == n as u8 + 1),
                "write {n} of {last} is not in the file"
            );
        }
        all += last;
    }
    assert!(all > 0);
}

/// `docker stop` and systemd ask with a signal. Whoever does not answer is killed after a while, and that looks like a fault.
#[test]
fn a_signal_ends_the_server_and_a_wrong_option_does_not_look_like_a_fault() {
    let server = |options: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_velocior")).args(options).stdout(Stdio::piped()).spawn().unwrap()
    };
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
        BufReader::new(p.stdout.take().unwrap()).read_line(&mut line).unwrap();
        assert!(line.starts_with("Ready on "), "{line}");
        fails(free, free, &data, &format!("another server uses {}", data.display()));
        assert_eq!(unsafe { libc::kill(p.id() as i32, signal) }, 0);
        assert_eq!(p.wait().unwrap().code(), Some(0));
    }
    let taken = std::net::TcpListener::bind(free).unwrap();
    let (address, data) = (taken.local_addr().unwrap().to_string(), folder("taken"));
    fails(&address, free, &data, &format!("cannot listen on {address} for --listen: "));
    fails(free, &address, &data, &format!("cannot listen on {address} for --metrics: "));
    // Root may write everywhere, but nobody can make a folder inside a file.
    fs::write(data.join("file"), "").unwrap();
    let inside = data.join("file/data");
    fails(free, free, &inside, &format!("cannot use the folder {}: ", inside.display()));
    assert_eq!(server(&["--no-such-option"]).wait().unwrap().code(), Some(2));
}

/// Whoever adds an option or a setting of a topic also says what it does, in a row of its own or together with others.
#[test]
fn every_option_and_every_topic_setting_is_documented() {
    let text = fs::read_to_string("docs/CONFIGURATION.md").unwrap();
    let first_cells = text.lines().filter_map(|l| l.strip_prefix("| `")?.split(" | ").next());
    let documented: Vec<&str> = first_cells.flat_map(|cell| cell.split([' ', ',', '`'])).collect();
    let help = Command::new(env!("CARGO_BIN_EXE_velocior")).arg("--help").output().unwrap().stdout;
    let help = String::from_utf8(help).unwrap();
    let options = help.split([' ', ',', '\n']).filter(|word| word.starts_with("--"));
    let missing: Vec<&str> =
        options.chain(TOPIC.iter().map(|k| k.name)).filter(|name| !documented.contains(name)).collect();
    assert!(missing.is_empty(), "docs/CONFIGURATION.md has no row for {missing:?}");
}
