//! What a start makes of the files that earlier runs have left.
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};
use stream_engine::{
    core::{Now, Settings},
    server::{files, open},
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
    open(Arc::new(files::System), data, settings, now).unwrap().journal.chunk()
}

#[test]
fn an_empty_chunk_does_not_end_the_journal() {
    let data = folder("empty");
    assert_eq!(run(&data, 1, false, 1 << 20), 1);
    // The power went, and took with it what was in the second one.
    fs::write(data.join("log/00000000000000000002-0.chunk"), vec![0; 300 << 10]).unwrap();
    assert_eq!(run(&data, 2, false, 1 << 20), 3);
    // Whatever the options are from then on: if the second one were the end, the next run would begin there again and the third one be gone.
    assert_eq!((run(&data, 3, true, 128 << 10), run(&data, 4, false, 256 << 10)), (4, 5));
}
