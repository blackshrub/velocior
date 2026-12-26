//! Threads that take turns. Only one of them runs at any time, and the test decides who goes on, so a run can be repeated.
use std::{
    cell::Cell,
    collections::BTreeMap,
    sync::{Arc, Mutex},
    thread::{self, Thread},
};

thread_local! {
    /// The number of this thread. The test itself has none.
    static ME: Cell<u64> = const { Cell::new(0) };
}

struct State {
    running: u64,
    test: Thread,
    waiting: BTreeMap<u64, Thread>,
}

pub struct Turns(Mutex<State>);

impl Turns {
    pub fn new() -> Arc<Turns> {
        Arc::new(Turns(Mutex::new(State { running: 0, test: thread::current(), waiting: BTreeMap::new() })))
    }

    /// Here somebody else may go on first.
    pub fn pass(&self) {
        let me = ME.get();
        if me == 0 {
            return;
        }
        {
            let mut s = self.0.lock().unwrap();
            s.waiting.insert(me, thread::current());
            s.running = 0;
            s.test.unpark();
        }
        while self.0.lock().unwrap().running != me {
            thread::park();
        }
    }

    /// Begins some work in a thread of its own, which waits for its first turn.
    pub fn start(self: &Arc<Self>, number: u64, work: impl FnOnce() + Send + 'static) {
        self.0.lock().unwrap().running = number;
        let turns = self.clone();
        thread::spawn(move || {
            ME.set(number);
            turns.pass();
            // A failed check ends the test, not only this thread.
            let ok = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).is_ok();
            let mut s = turns.0.lock().unwrap();
            s.running = if ok { 0 } else { u64::MAX };
            s.test.unpark();
        });
        self.wait();
    }

    pub fn waiting(&self) -> Vec<u64> {
        self.0.lock().unwrap().waiting.keys().copied().collect()
    }

    /// Lets one of the threads go on until it waits again or is done.
    pub fn go(&self, number: u64) {
        {
            let mut s = self.0.lock().unwrap();
            s.running = number;
            s.waiting.remove(&number).unwrap().unpark();
        }
        self.wait();
    }

    fn wait(&self) {
        loop {
            match self.0.lock().unwrap().running {
                0 => return,
                u64::MAX => panic!("a thread of the server failed"),
                _ => {}
            }
            thread::park();
        }
    }
}
