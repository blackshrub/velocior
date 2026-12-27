//! Threads that help with work of many parts. They stay for the next time, because to start one takes as long as to write a hundred kilobytes.
use std::{
    collections::VecDeque,
    sync::{Arc, Condvar, Mutex},
    thread,
};

#[derive(Default)]
pub struct Crew {
    calls: Arc<Calls>,
}

#[derive(Default)]
struct Calls {
    state: Mutex<State>,
    new: Condvar,
}

#[derive(Default)]
struct State {
    /// Each one is for a single helper.
    waiting: VecDeque<Arc<Call>>,
    /// Helpers without work.
    idle: usize,
}

/// Work that somebody waits for.
struct Call {
    /// It is there as long as `Crew::work` runs, and that waits until nobody uses it any more.
    work: *const (dyn Fn() + Sync),
    /// How many helpers are at it. None if it is over, so nobody may begin.
    busy: Mutex<Option<usize>>,
    done: Condvar,
}

// SAFETY: the work can be done by many threads at once, and everything else here is made for that.
unsafe impl Send for Call {}
unsafe impl Sync for Call {}

impl Crew {
    /// Does this work, and has up to `others` threads do the same at the same time. It is over when all of them are through.
    ///
    /// Whoever helps can come late, or not at all if the system allows no more threads. So every one of them goes on for as long as something is left.
    pub fn work(&self, others: usize, work: &(dyn Fn() + Sync)) {
        // SAFETY: only the lifetime is another one. `End` waits below until nobody uses it any more, whatever happens in between.
        let work_of_all: *const (dyn Fn() + Sync) = unsafe { std::mem::transmute(work) };
        let call = Arc::new(Call { work: work_of_all, busy: Mutex::new(Some(0)), done: Condvar::new() });
        let _end = End(&self.calls, &call);
        if others > 0 {
            let mut s = self.calls.state.lock().unwrap();
            s.waiting.extend((0..others).map(|_| call.clone()));
            for _ in s.idle..s.waiting.len() {
                let calls = self.calls.clone();
                if thread::Builder::new().name("hand".into()).spawn(move || calls.help()).is_err() {
                    break;
                }
                s.idle += 1;
            }
            drop(s);
            self.calls.new.notify_all();
        }
        work();
    }
}

impl Calls {
    fn help(&self) {
        let mut s = self.state.lock().unwrap();
        loop {
            let Some(call) = s.waiting.pop_front() else {
                s = self.new.wait(s).unwrap();
                continue;
            };
            s.idle -= 1;
            drop(s);
            call.help();
            drop(call);
            s = self.state.lock().unwrap();
            s.idle += 1;
        }
    }
}

impl Call {
    fn help(&self) {
        match &mut *self.busy.lock().unwrap() {
            Some(n) => *n += 1,
            None => return,
        }
        let _out = Out(self);
        // SAFETY: it is not over, and will not be before this thread is through.
        unsafe { (*self.work)() };
    }
}

/// A helper is through, even if its work has failed.
struct Out<'a>(&'a Call);

impl Drop for Out<'_> {
    fn drop(&mut self) {
        *self.0.busy.lock().unwrap().as_mut().unwrap() -= 1;
        self.0.done.notify_all();
    }
}

/// Ends a call.
struct End<'a>(&'a Calls, &'a Arc<Call>);

impl Drop for End<'_> {
    fn drop(&mut self) {
        // Whoever has not come yet is not needed any more.
        self.0.state.lock().unwrap().waiting.retain(|c| !Arc::ptr_eq(c, self.1));
        let busy = self.1.busy.lock().unwrap();
        *self.1.done.wait_while(busy, |b| *b != Some(0)).unwrap() = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::HashSet,
        sync::{
            Barrier,
            atomic::{AtomicUsize, Ordering::SeqCst},
        },
    };

    #[test]
    fn all_of_the_work_is_done_and_threads_stay() {
        let (crew, seen) = (Crew::default(), Mutex::new(HashSet::new()));
        let run = |count: usize, others| {
            let (next, sum) = (AtomicUsize::new(0), AtomicUsize::new(0));
            crew.work(others, &|| {
                seen.lock().unwrap().insert(thread::current().id());
                while let i = next.fetch_add(1, SeqCst)
                    && i < count
                {
                    sum.fetch_add(i, SeqCst);
                }
            });
            assert_eq!(sum.into_inner(), count * (count - 1) / 2);
        };
        for i in 1..500 {
            run(i, i % 5);
        }
        thread::scope(|s| (0..4).for_each(|_| drop(s.spawn(|| (1..300).for_each(|i| run(i, 3))))));
        // One and then four asked, together for thousands of helpers. Never more than sixteen were wanted at once, but some are just on their way back.
        assert!(seen.lock().unwrap().len() < 100, "no new threads without need");
        // They work at the same time: this only ends when three are there at once.
        let all = Barrier::new(3);
        crew.work(2, &|| {
            all.wait();
        });
    }
}
