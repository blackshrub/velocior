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
    core::{Now, Settings},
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
