use std::{net::SocketAddr, path::PathBuf, process::exit, time::Instant};
use velocior::{core::Settings, memory::Memory, server};

#[global_allocator]
static MEMORY: Memory = Memory;

const HELP: &str = "An event streaming server that speaks the Kafka protocol.

Usage: velocior [options]

  --listen ADDRESS      where to listen (0.0.0.0:9092)
  --advertise ADDRESS   the address clients are told to use (the one they connected to)
  --data FOLDER         where the data goes (./data)
  --confirm WHEN        when a record counts as stored (disk)
                        disk: once it is on disk, so that it survives a power cut
                        system: once the system has it, as in Kafka. The disk has it a moment later,
                        or some seconds later while it cannot keep up
  --partitions NUMBER   partitions of a topic when nobody says how many (1)
  --auto-create yes|no  whether a topic is made when a client asks for one that is not there (yes)
  --threads NUMBER      threads for connections (as many as processors, at most 8)
  --version, --help";

fn main() {
    let begin = Instant::now();
    let cores = std::thread::available_parallelism().map_or(2, |n| n.get());
    let mut options = server::Options {
        listen: SocketAddr::from(([0, 0, 0, 0], 9092)),
        data: PathBuf::from("data"),
        threads: cores.min(8),
        memory: 256 << 20,
        settings: Settings { seed: random(), run: random(), ..Default::default() },
    };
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
            _ => stop(&format!("there is no option {name}, see --help")),
        }
    }
    let data = options.data.display().to_string();
    match server::start(options) {
        Ok(address) => println!("Ready on {address} after {} ms, data in {data}", begin.elapsed().as_millis()),
        Err(e) => stop(&e.to_string()),
    }
    loop {
        std::thread::park();
    }
}

fn stop<T>(why: &str) -> T {
    eprintln!("velocior: {why}");
    exit(2)
}

fn random() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    // The standard library seeds this from the system, and each one is different.
    std::collections::hash_map::RandomState::new().build_hasher().finish()
}
