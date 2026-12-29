use std::{
    io::{self, IsTerminal},
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::exit,
    sync::mpsc,
    time::{Duration, Instant},
};
use velocior::{
    core::Settings,
    follow,
    front::{
        scram::{Mechanism, is_name},
        users::new_line,
    },
    memory::Memory,
    server::{self, Tls, UserFile},
};

#[global_allocator]
static MEMORY: Memory = Memory;

const HELP: &str = "An event streaming server that speaks the Kafka protocol.

Usage: velocior [options]
       velocior user NAME [--mechanism SCRAM-SHA-256|SCRAM-SHA-512]
                        asks for a password and prints the line that NAME needs in the file of users

  --listen ADDRESS      where to listen ([::]:9092, every address of the machine)
  --advertise ADDRESS   the address clients are told to use (the one they connected to). Those who came encrypted are
                        told the same name with the port of --tls
  --data FOLDER         where the data goes (./data)
  --confirm WHEN        when a record counts as stored (disk)
                        disk: once it is on disk, so that it survives a power cut
                        system: once the system has it, as in Kafka. The disk has it a moment later,
                        or some seconds later while it cannot keep up
  --max-log-size SIZE   how much of the disk all topics together may take, as in 800GB or 80% (no limit). Then the
                        oldest records are removed first, except those of topics without any retention
  --recent-memory SIZE  memory for the records that were written last, as in 8GB or 10%, so that consumers that are a
                        little behind do not wait for the disk (50%). Other programs get it as soon as they need it. With
                        0 there is none
  --follow ADDRESS      copy all topics and groups of the Kafka at this address, with their offsets, while it runs.
                        Until you start without this option, producers here are told to wait
  --partitions NUMBER   partitions of a topic when nobody says how many (1)
  --node-id N           broker number (1)
  --config KEY=VALUE    set an option for groups, transactions or producers, for example group.max.size=50. Repeat for more
                        options
  --auto-create yes|no  whether a topic is made when a client asks for one that is not there (yes)
  --tls ADDRESS         where to listen for encrypted connections, for example [::]:9093
  --cert FILE           the certificate for them, followed by those that vouch for it (PEM)
  --key FILE            the key of that certificate (PEM)
  --client-ca FILE      clients there have to show a certificate that is signed by one of these (PEM)
  --users FILE          clients have to sign in as somebody in this file, with SCRAM-SHA-256 or SCRAM-SHA-512, and those
                        who came encrypted also with PLAIN. The command above prints a line for it, and a line like
                        NAME:ROLE:readers gives a role. A change counts within a minute, and whoever has signed in
                        before stays connected
  --admin NAME          this user may do everything, and may be given more than once. All others then need an access
                        rule for what they do, as kafka-acls.sh makes them. Needs --users
  --without-rule deny|allow
                        what counts for a topic, a group or the server while no access rule is about it (deny)
  --threads NUMBER      threads for connections (as many as processors, at most 4)
  --metrics ADDRESS     where /live, /ready and /metrics for Prometheus answer over HTTP (nowhere)
  --version, --help";

fn main() {
    let begin = Instant::now();
    #[cfg(unix)]
    server::make_room_for_files();
    let cores = std::thread::available_parallelism().map_or(2, |n| n.get());
    let mut options = server::Options {
        listen: SocketAddr::from((Ipv6Addr::UNSPECIFIED, 9092)),
        tls: None,
        users: None,
        data: PathBuf::from("data"),
        threads: cores.min(4),
        memory: 256 << 20,
        settings: Settings { seed: random(), run: random(), ..Default::default() },
        metrics: None,
    };
    let (mut source, mut chosen, mut most, mut recent, mut metrics) = (None, false, None, None, None::<SocketAddr>);
    let (mut tls, mut cert, mut key, mut client_ca) = (None, None, None, None);
    let address =
        |value: &str| value.parse().unwrap_or_else(|_| stop(&format!("{value} is not an address like 0.0.0.0:9092")));
    let look = Duration::from_secs(60);
    let mut args = std::env::args().skip(1).peekable();
    if args.next_if(|a| a == "user").is_some() {
        return user(args);
    }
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
            "--listen" => (chosen, options.listen) = (true, address(&value)),
            "--tls" => tls = Some(address(&value)),
            "--cert" => cert = Some(PathBuf::from(value)),
            "--key" => key = Some(PathBuf::from(value)),
            "--client-ca" => client_ca = Some(PathBuf::from(value)),
            "--advertise" => match value.rsplit_once(':').and_then(|(h, p)| Some((h.to_string(), p.parse().ok()?))) {
                Some(a) => options.settings.advertised = Some(a),
                None => stop(&format!("--advertise does not accept {value}, but for example kafka.example.com:9092")),
            },
            "--users" => options.users = Some(UserFile { path: value.into(), look, patience: Duration::from_secs(30) }),
            "--admin" => options.settings.admins.push(value),
            "--without-rule" => match value.as_str() {
                "deny" => options.settings.open = false,
                "allow" => options.settings.open = true,
                _ => wrong(),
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
            "--node-id" => match value.parse() {
                Ok(n) if n >= 0 => options.settings.node = n,
                _ => wrong(),
            },
            "--config" => match value.split_once('=') {
                Some((name, value)) => options.settings.group_config.push((name.into(), value.into())),
                None => wrong(),
            },
            "--auto-create" => match value.as_str() {
                "yes" => options.settings.auto_create = true,
                "no" => options.settings.auto_create = false,
                _ => wrong(),
            },
            "--max-log-size" => most = Some(value),
            "--recent-memory" => recent = Some(value),
            "--threads" => {
                options.threads = value.parse().unwrap_or_else(|_| stop(&format!("{value} is not a number")))
            }
            "--metrics" => {
                let address =
                    value.parse().unwrap_or_else(|_| stop(&format!("{value} is not an address like 127.0.0.1:9308")));
                metrics = Some(address);
            }
            _ => stop(&format!("there is no option {name}, see --help")),
        }
    }
    if let Err(reason) = velocior::core::group_settings::validate(&options.settings.group_config) {
        stop::<()>(&reason);
    }
    options.settings.most = most.map(|text: String| match size(&text, || disk(&options.data)) {
        Some(most) if most >= 1_000_000_000 => most,
        Some(_) => stop("--max-log-size has to be 1GB or more"),
        None => stop(&format!("--max-log-size does not accept {text}, but for example 800GB, 1.5TiB or 80%")),
    });
    let text = recent.unwrap_or("50%".into());
    options.settings.recent = match size(&text, server::memory) {
        _ if text == "0" => 0,
        Some(size) if size >= 100_000_000 => size,
        // Nobody has asked for this much.
        size if text == "50%" => size.unwrap_or(0),
        Some(_) => stop("--recent-memory has to be 100MB or more, or 0 for none"),
        None => stop(&format!("--recent-memory does not accept {text}, but for example 8GB, 1.5GiB or 10%")),
    };
    let patience = Duration::from_secs(10);
    options.tls = match (tls, cert, key) {
        (Some(listen), Some(cert), Some(key)) => Some(Tls { listen, cert, key, client_ca, look, patience }),
        (Some(_), ..) => stop("--tls needs --cert and --key"),
        (None, None, None) if client_ca.is_none() => None,
        _ => stop("--cert, --key and --client-ca need --tls"),
    };
    if options.settings.guarded() && options.users.is_none() {
        stop("--admin needs --users")
    }
    if options.settings.open && !options.settings.guarded() {
        stop("--without-rule needs --admin")
    }
    if !chosen && !has_ipv6() {
        options.listen.set_ip(Ipv4Addr::UNSPECIFIED.into());
    }
    options.metrics = metrics.map(|address| {
        TcpListener::bind(address).unwrap_or_else(|e| fail(&format!("cannot listen on {address} for --metrics: {e}")))
    });
    let data = options.data.display().to_string();
    let word = options.settings.follower.clone();
    let ends = hold_signals();
    let ready = say_that_it_takes_long(begin, data.clone());
    let (address, secure) = server::start(options).unwrap_or_else(|e| fail(&e.to_string()));
    drop(ready);
    let secure = secure.map_or(String::new(), |a| format!(" and {a} (encrypted)"));
    println!("Ready on {address}{secure} after {} ms, data in {data}", begin.elapsed().as_millis());
    let follower = source.zip(word).map(|(source, word)| {
        follow::start(address, source, word, follow::LOOK).unwrap_or_else(|e| fail(&e.to_string()))
    });
    unsafe { libc::sigwait(&ends, &mut 0) };
    // What was acknowledged is where `--confirm` says already, so a server without a source has nothing to finish.
    let finished = follower.is_none_or(|f| f.finish_on_exit(Duration::from_secs(10)));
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

/// A number of bytes with its unit, or a share of all there are.
fn size(text: &str, all: impl Fn() -> Option<u64>) -> Option<u64> {
    let unit = text.find(|c: char| !c.is_ascii_digit() && c != '.')?;
    let number: f64 = text[..unit].parse().ok()?;
    let one = match &text[unit..] {
        "%" if number <= 100.0 => all()? as f64 / 100.0,
        "MB" => 1e6,
        "GB" => 1e9,
        "TB" => 1e12,
        "MiB" => (1u64 << 20) as f64,
        "GiB" => (1u64 << 30) as f64,
        "TiB" => (1u64 << 40) as f64,
        _ => return None,
    };
    Some((number * one) as u64)
}

/// The size of the disk with this folder, which may not be there yet.
fn disk(folder: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let folder = std::path::absolute(folder).ok()?;
    let there = folder.ancestors().find(|f| f.exists())?;
    let path = std::ffi::CString::new(there.as_os_str().as_bytes()).ok()?;
    // SAFETY: the call gets a valid path and only writes into `s`.
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    (unsafe { libc::statvfs(path.as_ptr(), &mut s) } == 0).then_some(s.f_blocks as u64 * s.f_frsize as u64)
}

const NOT_HERE: &str = "only a name and --mechanism are accepted here. Everybody on this machine can read the arguments of a program, \
so a password is typed when asked for, or comes from standard input";

/// The server never needs the password, only the line that is made from it.
fn user(mut args: impl Iterator<Item = String>) {
    let (mut name, mut mechanism) = (None, Mechanism::Sha256);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => return println!("{HELP}"),
            "--mechanism" => {
                let named = args.next().and_then(|m| Mechanism::named(&m));
                mechanism = named.unwrap_or_else(|| stop("--mechanism has to be SCRAM-SHA-256 or SCRAM-SHA-512"));
            }
            _ if name.is_none() && !arg.starts_with('-') => name = Some(arg),
            // This may be the password, so it is not repeated.
            _ => stop(NOT_HERE),
        }
    }
    let name = name.unwrap_or_else(|| stop("it needs a name: velocior user NAME"));
    if !is_name(&name) {
        stop("a name cannot be empty, begin with # or hold control characters")
    }
    let password = password().unwrap_or_else(|e| stop(&format!("the password cannot be used: {e}")));
    if password.is_empty() {
        stop("the password is empty")
    }
    println!("{}", new_line(&name, mechanism, &password));
}

/// Typed twice, because it is not shown and nobody would see a slip. Without a terminal it is one line from standard input.
fn password() -> io::Result<String> {
    let line = || {
        let mut text = String::new();
        io::stdin().read_line(&mut text)?;
        Ok::<_, io::Error>(text.lines().next().unwrap_or("").to_string())
    };
    if !io::stdin().is_terminal() {
        return line();
    }
    let done = |result| if result == 0 { Ok(()) } else { Err(io::Error::last_os_error()) };
    // SAFETY: the settings of a terminal are plain numbers, for which 0 is fine.
    let mut shown: libc::termios = unsafe { std::mem::zeroed() };
    // SAFETY: the system fills them in, and keeps no pointer to them.
    done(unsafe { libc::tcgetattr(0, &mut shown) })?;
    let mut hidden = shown;
    hidden.c_lflag = hidden.c_lflag & !libc::ECHO | libc::ECHONL;
    // SAFETY: the system only reads them, here and below.
    done(unsafe { libc::tcsetattr(0, libc::TCSAFLUSH, &hidden) })?;
    eprint!("Password: ");
    let first = line();
    eprint!("Once more: ");
    let second = line();
    // SAFETY: as above.
    done(unsafe { libc::tcsetattr(0, libc::TCSAFLUSH, &shown) })?;
    let (first, second) = (first?, second?);
    if first == second { Ok(first) } else { Err(io::Error::other("the two are not the same")) }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_have_a_unit() {
        let size = |text| size(text, || Some(2_000_000_000_000));
        let sizes = [("800GB", 800_000_000_000), ("1.5TiB", 1_649_267_441_664), ("80%", 1_600_000_000_000)];
        sizes.iter().for_each(|(text, bytes)| assert_eq!(size(text), Some(*bytes), "{text}"));
        ["", "800", "GB", "-1GB", "800gb", "101%", "1.2.3GB", "8 GB", "1e3GB"]
            .iter()
            .for_each(|text| assert_eq!(size(text), None, "{text}"));
        let (whole, part) = (disk(Path::new("/")).unwrap(), disk(Path::new("/no/such/folder")).unwrap());
        assert!(whole == part && whole > 0);
    }
}
