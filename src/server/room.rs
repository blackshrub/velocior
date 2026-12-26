//! How much the system still takes into its memory before it holds up whoever writes to files.
//!
//! What a program writes to a file is only in memory at first. From a lower limit on Linux brings it to the disk by itself, and halfway between
//! that and an upper limit it begins to stop the programs, for up to a fifth of a second each time. Both limits are parts of the memory that
//! could be used for this. They hold for the whole machine and once more for the memory group of the program: see `balance_dirty_pages` in the
//! source of Linux.
use std::{
    fs,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

/// For this long the settings of the system are taken as they were.
const OLD: Duration = Duration::from_secs(1);
/// The system keeps some memory for itself, and does not say here how much. So this part of the limit is never used.
const MARGIN: f64 = 0.03;

#[derive(Default)]
pub struct Room {
    since: Option<Instant>,
    limits: Limits,
    /// The memory group of this program, and those around it.
    groups: Vec<PathBuf>,
}

/// The lower limit and the upper one, in bytes if that is set, otherwise in percent of the memory.
#[derive(Default)]
struct Limits {
    bytes: [u64; 2],
    percent: [u64; 2],
}

impl Room {
    /// What it takes now, and what it would take if everything was on the disk. None if the system does not say it.
    pub fn now(&mut self) -> Option<(u64, u64)> {
        if self.since.is_none_or(|t| t.elapsed() > OLD) {
            let one = |name| fs::read_to_string(Path::new("/proc/sys/vm").join(name)).ok()?.trim().parse().ok();
            self.limits = Limits {
                bytes: [one("dirty_background_bytes")?, one("dirty_bytes")?],
                percent: [one("dirty_background_ratio")?, one("dirty_ratio")?],
            };
            self.groups = groups().unwrap_or_default();
            self.since = Some(Instant::now());
        }
        // The numbers of a group can be old: while only the disk works, they change once for every 17 MB, and otherwise after two seconds. Whoever
        // asks for the time its programs have used gets that one up to date, and all others with it. Later versions of Linux keep them apart.
        let _ = self.groups.first().map(|g| fs::read(g.join("cpu.stat")));
        let group = self.groups.first().and_then(|g| fs::read_to_string(g.join("memory.stat")).ok());
        let free = self.groups.iter().filter_map(|g| free(g)).fold(f64::MAX, f64::min);
        room(&self.limits, &fs::read_to_string("/proc/meminfo").ok()?, group.map(|g| (g, free)))
    }
}

/// `machine` is what the system tells about all memory. `group` is the same about that of the memory group, and how much more it can get.
fn room(limits: &Limits, machine: &str, group: Option<(String, f64)>) -> Option<(u64, u64)> {
    let all = |name| Some(number(machine, name)? * 1024.0);
    let busy = all("Dirty:")? + all("Writeback:")?;
    let most = all("MemFree:")? + all("Active(file):")? + all("Inactive(file):")?;
    let part = |i: usize| match limits.bytes[i] {
        0 => limits.percent[i] as f64 / 100.0,
        bytes => (bytes as f64 / most).min(1.0),
    };
    let (low, high) = (part(0), part(1));
    let stop = (if low < high { low } else { high / 2.0 } + high) / 2.0 * (1.0 - MARGIN);
    let mut room = (stop * most - busy, stop * most);
    if let Some((stat, free)) = group {
        let own = |name| number(&stat, name);
        let (files, own_busy) =
            (own("active_file ")? + own("inactive_file ")?, own("file_dirty ")? + own("file_writeback ")?);
        // Memory that is free or that others only use for files counts too, as far as the group can get it.
        let others = most - busy - (files - own_busy).max(0.0);
        let all = stop * (files + others.clamp(0.0, free));
        if all - own_busy < room.0 {
            room = (all - own_busy, all);
        }
    }
    Some((room.0.max(0.0) as u64, room.1 as u64))
}

/// What comes after a name in a list with one entry in each line.
fn number(list: &str, name: &str) -> Option<f64> {
    list.lines().find_map(|l| l.strip_prefix(name))?.split_whitespace().next()?.parse().ok()
}

fn groups() -> Option<Vec<PathBuf>> {
    let all = fs::read_to_string("/proc/self/cgroup").ok()?;
    let own = all.lines().find_map(|l| l.strip_prefix("0::/"))?;
    Some(Path::new(own).ancestors().map(|p| Path::new("/sys/fs/cgroup").join(p)).collect())
}

/// How much more memory a group can get, if there is a limit.
fn free(group: &Path) -> Option<f64> {
    let one = |name| fs::read_to_string(group.join(name)).ok()?.trim().parse::<f64>().ok();
    let most = one("memory.max").unwrap_or(f64::MAX).min(one("memory.high").unwrap_or(f64::MAX));
    Some((most - one("memory.current")?).max(0.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_nearer_limit_counts() {
        const MB: f64 = 1048576.0;
        let machine = "MemTotal: 9999999 kB\nMemFree: 512000 kB\nActive(file): 204800 kB\nInactive(file): 307200 kB\nDirty: 10240 kB\n\
                       Writeback: 20480 kB\nWritebackTmp: 7 kB\n";
        let mb = |limits: &Limits, group| (room(limits, machine, group).unwrap().0 as f64 / MB).round();
        let percent = Limits { bytes: [0; 2], percent: [10, 20] };
        // It could use 1000 MB for this. At 15 percent it stops programs, 3 percent of that are left alone, and 30 MB are not on disk yet.
        assert_eq!(mb(&percent, None), (1000.0 * 0.15 * 0.97 - 30.0_f64).round());
        assert_eq!(mb(&Limits { bytes: [100 << 20, 200 << 20], ..percent }, None), (150.0 * 0.97 - 30.0_f64).round());
        assert_eq!(mb(&Limits { percent: [30, 20], ..percent }, None), (150.0 * 0.97 - 30.0_f64).round());
        // The group has files of 100 MB, 20 of them not on disk yet, and can get 300 MB more, or only what others do not need.
        let stat = || {
            "file 9\nfile_dirty 15728640\nfile_writeback 5242880\ninactive_file 52428800\nactive_file 52428800\n"
                .to_owned()
        };
        assert_eq!(mb(&percent, Some((stat(), 300.0 * MB))), (400.0 * 0.15 * 0.97 - 20.0_f64).round());
        assert_eq!(mb(&percent, Some((stat(), f64::MAX))), mb(&percent, None), "a group without a limit");
        assert_eq!(room(&percent, machine, Some((stat(), 0.0))).unwrap().0, 0);
        let all = |group| (room(&percent, machine, group).unwrap().1 as f64 / MB).round();
        assert_eq!((all(None), all(Some((stat(), 300.0 * MB)))), ((1000.0 * 0.15 * 0.97_f64).round(), 58.0));
        assert_eq!(room(&percent, "MemFree: 7 kB", None), None);
    }
}
