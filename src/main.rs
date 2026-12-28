use std::{
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener},
    path::PathBuf,
    process::exit,
    sync::mpsc,
    time::{Duration, Instant},
};
use velocior::{core::Settings, follow, memory::Memory, server};

#[global_allocator]
static MEMORY: Memory = Memory;

const HELP: &str = "An event streaming server that speaks the Kafka protocol.

Usage: velocior [options]

  --listen ADDRESS      where to listen ([::]:9092, every address of the machine)
  --advertise ADDRESS   the address clients are told to use (the one they connected to)
  --data FOLDER         where the data goes (./data)
  --confirm WHEN        when a record counts as stored (disk)
                        disk: once it is on disk, so that it survives a power cut
                        system: once the system has it, as in Kafka. The disk has it a moment later,
                        or some seconds later while it cannot keep up
  --follow ADDRESS      copy all topics and groups of the Kafka at this address, with their offsets, while it runs.
                        Until you start without this option, producers here are told to wait
  --partitions NUMBER   partitions of a topic when nobody says how many (1)
  --auto-create yes|no  whether a topic is made when a client asks for one that is not there (yes)
  --threads NUMBER      threads for connections (as many as processors, at most 4)
  --metrics ADDRESS     where /live, /ready and /metrics for Prometheus answer over HTTP (nowhere)
  --version, --help";

fn main() {
    let begin = Instant::now();
    let cores = std::thread::available_parallelism().map_or(2, |n| n.get());
    let mut options = server::Options {
        listen: SocketAddr::from((Ipv6Addr::UNSPECIFIED, 9092)),
        data: PathBuf::from("data"),
        threads: cores.min(4),
        memory: 256 << 20,
        settings: Settings { seed: random(), run: random(), ..Default::default() },
        metrics: None,
    };
    let (mut source, mut chosen) = (None, false);
    let mut args = std::env::args().skip(1);
    while let Some(name) = args.next() {
        if name == "--help" || name == "-h" {
            return println!("{HELP}");
        }
        if name == "--version" {
            return println!("{}", env!("CARGO_PKG_VERSION"));
        }
        let value = args.next().unwrap_or_else(|| stop(&format!("{name} needs a value")));
        let wrong = || stop::<()>(&format!("{name} does not accept {value}"));
        match name.as_str() {
            "--listen" => {
                chosen = true;
                options.listen =
                    value.parse().unwrap_or_else(|_| stop(&format!("{value} is not an address like 0.0.0.0:9092")))
            }
            "--advertise" => match value.rsplit_once(':').and_then(|(h, p)| Some((h.to_string(), p.parse().ok()?))) {
                Some(a) => options.settings.advertised = Some(a),
                None => wrong(),
            },
            "--data" => options.data = value.into(),
            "--confirm" => match value.as_str() {
                "disk" => options.settings.durable = true,
                "system" => options.settings.durable = false,
                _ => wrong(),
            },
            "--follow" => match value.rsplit_once(':').and_then(|(h, p)| Some((h, p.parse::<u16>().ok()?))) {
                Some((host, _)) if !host.is_empty() => {
                    options.settings.follower = Some(format!("{:016x}{:016x}", random(), random()));
                    source = Some(value);
                }
                _ => wrong(),
            },
            "--partitions" => match value.parse() {
                Ok(n) if (1..=options.settings.most_partitions).contains(&n) => options.settings.partitions = n,
                _ => wrong(),
            },
            "--auto-create" => match value.as_str() {
                "yes" => options.settings.auto_create = true,
                "no" => options.settings.auto_create = false,
                _ => wrong(),
            },
            "--threads" => {
                options.threads = value.parse().unwrap_or_else(|_| stop(&format!("{value} is not a number")))
            }
            "--metrics" => {
                let address: SocketAddr =
                    value.parse().unwrap_or_else(|_| stop(&format!("{value} is not an address like 127.0.0.1:9308")));
                let listener = TcpListener::bind(address)
                    .unwrap_or_else(|e| fail(&format!("cannot listen on {value} for --metrics: {e}")));
                options.metrics = Some(listener);
            }
            _ => stop(&format!("there is no option {name}, see --help")),
        }
    }
    if !chosen && !has_ipv6() {
        options.listen.set_ip(Ipv4Addr::UNSPECIFIED.into());
    }
    let data = options.data.display().to_string();
    let word = options.settings.follower.clone();
    let ends = hold_signals();
    let ready = say_that_it_takes_long(begin, data.clone());
    let address = server::start(options).unwrap_or_else(|e| fail(&e.to_string()));
    drop(ready);
    println!("Ready on {address} after {} ms, data in {data}", begin.elapsed().as_millis());
    let follower = source.zip(word).map(|(source, word)| {
        follow::start(address, source, word, follow::LOOK).unwrap_or_else(|e| fail(&e.to_string()))
    });
    unsafe { libc::sigwait(&ends, &mut 0) };
    // What was acknowledged is where `--confirm` says already, so a server without a source has nothing to finish.
    let finished = follower.is_none_or(|f| f.finish(Duration::from_secs(10)));
    exit(if finished { 0 } else { 1 });
}

/// Until the answer is dropped, a line after one second and then every ten seconds. A start waits for the disk, and that can be busy with other programs.
fn say_that_it_takes_long(begin: Instant, data: String) -> mpsc::Sender<()> {
    let (ready, wait) = mpsc::channel();
    std::thread::spawn(move || {
        let mut time = Duration::from_secs(1);
        while wait.recv_timeout(time) == Err(mpsc::RecvTimeoutError::Timeout) {
            eprintln!(
                "Still starting after {} s: waiting for the disk with the data in {data}",
                begin.elapsed().as_secs()
            );
            time = Duration::from_secs(10);
        }
    });
    ready
}

/// Asks for `::1`, because `[::]` can still be taken where a setting of the system has switched IPv6 off, and then `--follow` would not
/// reach its own server.
fn has_ipv6() -> bool {
    let missing = |e: std::io::Error| matches!(e.raw_os_error(), Some(libc::EAFNOSUPPORT | libc::EADDRNOTAVAIL));
    !TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).is_err_and(missing)
}

/// The signals that end a program. They wait for `sigwait`, in this thread and in all that it starts from now on. Without this the first process
/// of a container would not even notice them.
fn hold_signals() -> libc::sigset_t {
    unsafe {
        let mut set = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::sigaddset(&mut set, libc::SIGINT);
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        set
    }
}

/// The options are wrong. No restart can help.
fn stop<T>(why: &str) -> T {
    eprintln!("velocior: {why}");
    exit(2)
}

fn fail<T>(why: &str) -> T {
    eprintln!("velocior: {why}");
    exit(1)
}

fn random() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    // The standard library seeds this from the system, and each one is different.
    std::collections::hash_map::RandomState::new().build_hasher().finish()
}
