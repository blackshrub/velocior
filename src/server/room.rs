//! How much the system keeps in its memory before it writes that to the disk by itself.
//!
//! What a program writes to a file is only in memory at first. From a lower limit on Linux brings it to the disk, and halfway between that and an
//! upper limit it begins to stop the programs, for up to a fifth of a second each time. Both limits are parts of the memory that could be used for
//! this. They hold for the whole machine and once more for the memory group of the program: see `balance_dirty_pages` in the source of Linux.
use std::{
    fs::{self, File},
    io::{Read, Seek},
    path::Path,
    time::{Duration, Instant},
};

/// For this long the settings of the system are taken as they were, and so is the memory group.
const OLD: Duration = Duration::from_secs(1);
/// The system keeps some memory for itself, and does not say here how much. So this part of the limit is never used.
const MARGIN: f64 = 0.03;

/// How much of what was written to files is only in the memory of the system, in bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Room {
    pub used: u64,
    /// So much of that is on its way to the disk right now.
    pub sent: u64,
    /// From here on the system brings it to the disk by itself, the oldest files first.
    pub most: u64,
    /// Nobody gets further than this. Halfway between the two it begins to hold back whoever writes.
    pub high: u64,
}

#[derive(Default)]
pub struct Gauge {
    since: Option<Instant>,
    limits: Limits,
    /// What the system says about its memory. These files stay open, because somebody asks many times a second.
    machine: Option<File>,
    group: Option<Group>,
}

/// The memory group of this program: how much time its programs have used, what is in its memory, and the limit of this group and of each one around
/// it, with what they have now.
struct Group {
    time: File,
    memory: File,
    limits: Vec<(f64, File)>,
}

/// The lower limit and the upper one, in bytes if that is set, otherwise in percent of the memory.
#[derive(Default)]
struct Limits {
    bytes: [u64; 2],
    percent: [u64; 2],
}

impl Gauge {
    /// None if the system does not say it.
    pub fn now(&mut self) -> Option<Room> {
        if self.since.is_none_or(|t| t.elapsed() > OLD) {
            let one = |name| fs::read_to_string(Path::new("/proc/sys/vm").join(name)).ok()?.trim().parse().ok();
            self.limits = Limits {
                bytes: [one("dirty_background_bytes")?, one("dirty_bytes")?],
                percent: [one("dirty_background_ratio")?, one("dirty_ratio")?],
            };
            self.machine = File::open("/proc/meminfo").ok();
            self.group = Group::own();
            self.since = Some(Instant::now());
        }
        // The numbers of a group can be old: while only the disk works, they change once for every 17 MB, and otherwise after two seconds. Whoever
        // asks for the time its programs have used gets that one up to date, and all others with it. Later versions of Linux keep them apart.
        let group = self.group.as_ref().and_then(|g| read(&g.time).and_then(|_| Some((read(&g.memory)?, g.free()))));
        room(&self.limits, &read(self.machine.as_ref()?)?, group)
    }
}

/// So much memory the server can get: all that the machine has, or what its memory group may use.
pub fn memory() -> Option<u64> {
    let all = number(&fs::read_to_string("/proc/meminfo").ok()?, "MemTotal:")? * 1024.0;
    let limits = Group::own().into_iter().flat_map(|g| g.limits).map(|l| l.0);
    Some(limits.fold(all, f64::min) as u64)
}

/// `machine` is what the system tells about all memory. `group` is the same about that of the memory group, and how much more it can get.
fn room(limits: &Limits, machine: &str, group: Option<(String, f64)>) -> Option<Room> {
    let all = |name| Some(number(machine, name)? * 1024.0);
    let mut sent = all("Writeback:")?;
    let busy = all("Dirty:")? + sent;
    let most = all("MemFree:")? + all("Active(file):")? + all("Inactive(file):")?;
    let part = |i: usize| match limits.bytes[i] {
        0 => limits.percent[i] as f64 / 100.0,
        bytes => (bytes as f64 / most).min(1.0),
    };
    let high = part(1);
    let low = Some(part(0)).filter(|l| *l < high).unwrap_or(high / 2.0);
    let (mut used, mut all) = (busy, most);
    if let Some((stat, free)) = group {
        let own = |name| number(&stat, name);
        let (files, own_sent) = (own("active_file ")? + own("inactive_file ")?, own("file_writeback ")?);
        let own_busy = own("file_dirty ")? + own_sent;
        // Memory that is free or that others only use for files counts too, as far as the group can get it.
        let others = most - busy - (files - own_busy).max(0.0);
        let own_all = files + others.clamp(0.0, free);
        if low * own_all - own_busy < low * all - used {
            (used, sent, all) = (own_busy, own_sent, own_all);
        }
    }
    let limit = |part: f64| (part * (1.0 - MARGIN) * all) as u64;
    Some(Room { used: used as u64, sent: sent as u64, most: limit(low), high: limit(high) })
}

/// What comes after a name in a list with one entry in each line.
fn number(list: &str, name: &str) -> Option<f64> {
    list.lines().find_map(|l| l.strip_prefix(name))?.split_whitespace().next()?.parse().ok()
}

/// What such a file says now.
fn read(mut file: &File) -> Option<String> {
    let mut text = String::with_capacity(8 << 10);
    file.rewind().ok()?;
    file.read_to_string(&mut text).ok()?;
    Some(text)
}

impl Group {
    fn own() -> Option<Group> {
        let all = fs::read_to_string("/proc/self/cgroup").ok()?;
        let own = Path::new("/sys/fs/cgroup").join(all.lines().find_map(|l| l.strip_prefix("0::/"))?);
        let limit = |group: &Path| {
            let one = |name| fs::read_to_string(group.join(name)).ok()?.trim().parse::<f64>().ok();
            let most = one("memory.max").into_iter().chain(one("memory.high")).reduce(f64::min)?;
            Some((most, File::open(group.join("memory.current")).ok()?))
        };
        Some(Group {
            time: File::open(own.join("cpu.stat")).ok()?,
            memory: File::open(own.join("memory.stat")).ok()?,
            limits: own.ancestors().take_while(|p| p.starts_with("/sys/fs/cgroup")).filter_map(limit).collect(),
        })
    }

    /// How much more memory it can get.
    fn free(&self) -> f64 {
        let left = |(most, now): &(f64, File)| Some((most - read(now)?.trim().parse::<f64>().ok()?).max(0.0));
        self.limits.iter().filter_map(left).fold(f64::MAX, f64::min)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_nearer_limit_counts() {
        const MB: f64 = 1048576.0;
        let machine = "MemTotal: 9999999 kB\nMemFree: 512000 kB\nActive(file): 204800 kB\nInactive(file): 307200 kB\nDirty: 10240 kB\n\
                       Writeback: 20480 kB\nWritebackTmp: 7 kB\n";
        let left = |r: Room| r.most.saturating_sub(r.used);
        let free = |limits: &Limits, group| (left(room(limits, machine, group).unwrap()) as f64 / MB).round();
        let percent = Limits { bytes: [0; 2], percent: [10, 20] };
        // It could use 1000 MB for this. At 10 percent the system begins to write, 3 percent of that are left alone, and 30 MB are not on disk yet.
        assert_eq!(free(&percent, None), (1000.0 * 0.1 * 0.97 - 30.0_f64).round());
        assert_eq!(free(&Limits { bytes: [120 << 20, 200 << 20], ..percent }, None), (120.0 * 0.97 - 30.0_f64).round());
        // The lower limit is only one if it is lower.
        assert_eq!(free(&Limits { percent: [30, 24], ..percent }, None), (120.0 * 0.97 - 30.0_f64).round());
        let mb = |bytes: u64| (bytes as f64 / MB).round();
        let whole = room(&percent, machine, None).unwrap();
        assert_eq!([mb(whole.used), mb(whole.sent), mb(whole.high)], [30.0, 20.0, 194.0]);
        // The group has files of 100 MB, 20 of them not on disk yet, and can get 300 MB more, or only what others do not need.
        let stat = || {
            "file 9\nfile_dirty 15728640\nfile_writeback 5242880\ninactive_file 52428800\nactive_file 52428800\n"
                .to_owned()
        };
        assert_eq!(free(&percent, Some((stat(), 300.0 * MB))), (400.0 * 0.1 * 0.97 - 20.0_f64).round());
        assert_eq!(free(&percent, Some((stat(), f64::MAX))), free(&percent, None), "a group without a limit");
        let full = room(&percent, machine, Some((stat(), 0.0))).unwrap();
        assert_eq!((left(full), mb(full.sent), mb(full.high)), (0, 5.0, (100.0 * 0.2 * 0.97_f64).round()));
        assert_eq!(room(&percent, "MemFree: 7 kB", None), None);
    }
}
