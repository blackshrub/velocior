//! The server under everything that can go wrong with a machine: power cuts, kills, a full disk, and threads that go on in any order.
//!
//! Each run follows from one number. `SEED=5 cargo test --test simulation` repeats run 5 alone, and `RUNS=100000` does that many.
/// Tells the whole story of a run, for `TRACE=1 SEED=5`.
macro_rules! trace {
    ($($words:tt)*) => {
        if *crate::TRACE {
            let time = crate::CLOCK.load(std::sync::atomic::Ordering::Relaxed);
            eprintln!("{time:>10} {}", format_args!($($words)*))
        }
    };
}

mod any;
mod clients;
mod files;
mod follow;
mod group_settings;
mod groups;
mod hostile;
mod limits;
mod moments;
mod rules;
mod sides;
mod tools;
mod transactions;
mod turns;
mod two_phase;
mod world;

use clients::Clients;
use groups::Groups;
use hostile::Hostile;
use limits::Operator;
use rules::Guard;
use std::sync::{
    LazyLock, Mutex,
    atomic::{AtomicI64, AtomicU64, Ordering::Relaxed},
};
use velocior::buf::BLOCK;
use world::World;

/// The same as in the server, as the time that its work takes is measured.
#[global_allocator]
static MEMORY: velocior::memory::Memory = velocior::memory::Memory;

static TRACE: LazyLock<bool> = LazyLock::new(|| std::env::var("TRACE").is_ok());
/// The time in the run that is told.
static CLOCK: AtomicI64 = AtomicI64::new(0);

/// One life of a server, with everything that happens to it.
fn run(seed: u64) -> [u64; 11] {
    let mut w = World::new(seed);
    // In some runs the disk is full of records sooner or later, and nothing may be lost by that either.
    if w.random.below(4) == 0 {
        w.model.set_size(w.chunk() / BLOCK * (8 + w.random.below(60) as usize));
    }
    let (mut c, mut g, mut h, mut guard) = (Clients::new(&mut w), Groups::new(), Hostile::new(), Guard::new(&mut w));
    w.start(true);
    guard.begin(&mut w);
    let mut operator = Operator::new(&mut w);
    let mut steps = 0;
    // In some runs there are only producers, in others consumers do most of the work.
    let social = [0, 10, 25][w.random.below(3) as usize];
    let lively = 1 + w.random.below(20);
    // In some the server likes to end just when somebody has heard something new, or when a file is gone, which is when it hurts most.
    let cruel = [0, 0, 100, 30][w.random.below(4) as usize];
    // And in some there is somebody who sends whatever hurts.
    let evil = [0, 0, 5, 30][w.random.below(4) as usize];
    let (mut full, mut gone) = (false, 0);
    while steps < 3000 {
        steps += 1;
        if w.random.below(100) < evil {
            h.act(&mut w, &c);
        }
        if steps % 8 == 0 {
            guard.act(&mut w, &c);
            operator.act(&mut w);
        }
        match w.random.below(100) {
            0..60 => drop(w.turn()),
            n @ 60..90 if n < 60 + social => g.act(&mut w, &mut c),
            60..90 if c.open() < 60 && w.random.below(20) < lively => c.act(&mut w),
            90..98 => {
                let time = w.random.below(if social > 0 { 400 } else { 4 }) as i64;
                w.pass(time);
            }
            98 if w.random.below(3) == 0 => {
                // Quiet for a while, or for days.
                let time = [100, 20_000, 3_600_000, 100_000_000, 1_000_000_000][w.random.below(5) as usize];
                let time = w.random.below(time) as i64;
                c.grow_old(&w, time);
                w.pass(time);
            }
            99 => match w.random.below(6) {
                0 => w.end_soon(),
                1 => w.end(),
                2 => {
                    full = !full;
                    w.model.set_full(full);
                }
                _ => {}
            },
            _ => {}
        }
        if full && steps % 100 == 0 {
            full = false;
            w.model.set_full(false);
            w.retry();
        }
        if w.runs() {
            let before = c.facts();
            g.hear(&mut w, &mut c);
            c.hear(&mut w);
            h.hear(&mut w);
            guard.hear(&mut w);
            operator.hear(&mut w);
            // Some answers come too late for those who asked.
            w.answers.retain(|a| g.asks(a.0) || c.asks(a.0));
            let news = c.facts() > before || std::mem::replace(&mut gone, w.model.gone()) < w.model.gone();
            if cruel > 0 && news && w.random.below(cruel) == 0 {
                w.end();
            }
        }
        while !w.runs() {
            full = false;
            w.model.set_full(false);
            c.disconnect(&w);
            g.disconnect(&w);
            h.disconnect();
            guard.disconnect();
            operator.disconnect();
            let unsure = w.start(false);
            let certain = c.lost(unsure);
            g.lost(c.expected, certain);
            c.check(&mut w);
            if w.runs() {
                g.check(&mut w, &mut c);
            }
            guard.check(&mut w, &mut c, unsure);
            operator.check(&mut w, &mut c, unsure);
        }
    }
    w.model.go_on();
    w.model.set_full(false);
    w.model.set_size(usize::MAX);
    w.retry();
    c.settle(&mut w);
    g.settle(&mut w, &mut c);
    guard.settle(&mut w);
    operator.settle(&mut w);
    h.leave(&mut w);
    g.leave_all(&mut w);
    c.leave(&mut w);
    g.gone(&mut w, &mut c);
    // The next start finds the moments of everything that is left.
    w.end();
    guard.disconnect();
    operator.disconnect();
    while !w.runs() {
        let unsure = w.start(true);
        guard.check(&mut w, &mut c, unsure);
        operator.check(&mut w, &mut c, unsure);
    }
    c.check_order(&w);
    [
        w.starts,
        w.crashes,
        c.checked,
        g.commits,
        h.answers,
        w.merges,
        w.full,
        guard.answers,
        operator.changes,
        w.compacted,
        h.placed,
    ]
}

/// Much more is sent than the disk can take, and every partition may only keep a little. Nobody helps the server, so it has to make room by itself, every
/// time, also after a power cut.
fn small_disk(seed: u64) -> [u64; 5] {
    let mut w = World::new(seed);
    let mut c = Clients::new(&mut w);
    (w.same, w.settings.auto_create) = (true, false);
    // Enough for what waits, for making one segment, and for the last batch of each topic, which may be the only one that is left in its segment.
    let size = 2 * w.settings.queue + w.chunk() * (18 + w.random.below(16) as usize);
    w.model.set_size(size / BLOCK);
    // One request is not much longer than a chunk, as with the sizes of a real server.
    (c.size, c.most) = (20_000, Some(1 + w.random.below(1000) as i64));
    w.start(true);
    c.create(&mut w);
    for _ in 0..12 {
        for _ in 0..200 {
            match w.random.below(100) {
                0..60 => drop(w.turn()),
                60..90 if c.open() < 60 => c.act(&mut w),
                90..99 => {
                    let time = w.random.below(4) as i64;
                    w.pass(time);
                }
                99 if w.random.below(4) == 0 => w.end(),
                _ => {}
            }
            if w.runs() {
                c.hear(&mut w);
            }
            while !w.runs() {
                c.disconnect(&w);
                let unsure = w.start(false);
                c.lost(unsure);
                c.check(&mut w);
            }
        }
        w.model.go_on();
        for _ in 0..20 {
            w.pass(1000);
            c.settle(&mut w);
        }
        let before = c.refusals;
        (0..5).for_each(|_| c.produce(&mut w));
        c.settle(&mut w);
        assert_eq!(c.refusals, before, "there is still no space for new records");
    }
    c.leave(&mut w);
    [w.starts, w.crashes, c.checked, c.refusals, c.stored / size as u64]
}

/// After so many failures the other runs would tell nothing new.
const MANY: usize = 20;
/// What is counted there may not cost one acknowledged record.
const DEFAULT: &str = "crashes with the default setting";

/// Many runs of one story. Each returns how much there was of these things. A run that fails does so again, because it follows from its
/// number. Only the limits on the time are different: on a busy machine one of them can be reached once, and that says nothing.
fn runs<const N: usize>(run: fn(u64) -> [u64; N], what: [&str; N]) -> (u64, [u64; N]) {
    let number = |name: &str| std::env::var(name).ok().and_then(|v| v.parse::<u64>().ok());
    if let Some(seed) = number("SEED") {
        let counts = run(seed);
        eprintln!("{counts:?}");
        return (1, counts);
    }
    let (runs, first) = (number("RUNS").unwrap_or(200), number("FIRST").unwrap_or(1));
    let threads = number("THREADS").unwrap_or(4);
    let (next, sums, failed) = (AtomicU64::new(first), [const { AtomicU64::new(0) }; N], Mutex::new(Vec::new()));
    std::thread::scope(|s| {
        let work = || {
            while failed.lock().unwrap().len() < MANY {
                let seed = next.fetch_add(1, Relaxed);
                if seed >= first + runs {
                    return;
                }
                let once = std::panic::catch_unwind(|| run(seed));
                match once.or_else(|_| std::panic::catch_unwind(|| run(seed))) {
                    Ok(counts) => {
                        for (sum, n) in sums.iter().zip(counts) {
                            sum.fetch_add(n, Relaxed);
                        }
                    }
                    Err(_) => {
                        eprintln!("SEED={seed} fails");
                        failed.lock().unwrap().push(seed)
                    }
                }
            }
        };
        (0..threads).for_each(|_| drop(s.spawn(work)));
    });
    let sums = sums.map(|sum| sum.into_inner());
    let list: Vec<_> = sums.iter().zip(what).map(|(sum, what)| format!("{sum} {what}")).collect();
    let done = next.load(Relaxed).min(first + runs) - first;
    eprintln!("{done} runs with {}", list.join(", "));
    let mut failed = failed.into_inner().unwrap();
    failed.sort_unstable();
    assert!(failed.is_empty(), "these runs failed, repeat each with SEED: {failed:?}");
    (done, sums)
}

#[test]
fn nothing_that_was_promised_is_ever_lost() {
    let what = [
        "starts",
        DEFAULT,
        "batches",
        "offsets",
        "hostile requests",
        "merges",
        "times too much of all topics",
        "questions about access",
        "changes of limits",
        "compacted batches",
        "positions in hostile transactions",
    ];
    let (runs, sums) = runs(run, what);
    assert!(runs < 100 || sums[10] > runs / 2, "only {} positions in hostile transactions", sums[10]);
    assert!(runs < 100 || sums[9] > runs, "only {} batches were compacted", sums[9]);
    assert!(runs < 100 || sums[5] > runs, "old segments were only merged {} times", sums[5]);
    assert!(runs < 100 || sums[6] > runs / 10, "the limit for all topics was only passed {} times", sums[6]);
    assert!(runs < 100 || sums[7] > runs * 10, "only {} questions about access were answered", sums[7]);
}

#[test]
fn everybody_gets_what_the_limits_say() {
    let (runs, sums) = runs(limits::run, ["requests", "of them after a wait", "seconds"]);
    assert!(runs < 100 || sums[1] > sums[0] / 4, "only {} requests of {} had to wait", sums[1], sums[0]);
}

#[test]
fn a_full_disk_makes_room_by_itself() {
    runs(small_disk, ["starts", DEFAULT, "batches", "refusals", "times as much as the disk can take"]);
}

#[test]
fn a_copy_keeps_every_offset() {
    runs(follow::run, ["starts", "batches", "records", "searches"]);
}

#[test]
fn a_transaction_counts_as_a_whole_or_not_at_all() {
    let what = [
        "starts",
        DEFAULT,
        "batches",
        "commits",
        "aborts",
        "refusals",
        "batches that were read",
        "positions",
        "ended by a tool",
    ];
    let (runs, sums) = runs(transactions::run, what);
    assert!(runs < 100 || sums[3] > runs * 3, "only {} transactions were committed", sums[3]);
    assert!(runs < 100 || sums[5] > runs, "only {} requests came too late", sums[5]);
    assert!(runs < 100 || sums[8] > runs / 2, "only {} transactions were ended by a tool", sums[8]);
}

#[test]
fn a_database_and_a_topic_have_the_same_in_the_end() {
    let what =
        ["starts", "transfers", "in the database", "committed by the next program", "aborted by it", "long waits"];
    let (runs, sums) = runs(two_phase::run, what);
    assert!(runs < 100 || sums[3] > runs / 4, "only {} were committed by the next program", sums[3]);
    assert!(runs < 100 || sums[4] > runs / 4, "only {} were aborted by the next program", sums[4]);
}
