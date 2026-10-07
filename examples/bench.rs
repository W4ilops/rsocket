//! Loopback benchmarks for any server that relays on 127.0.0.1:2000 (the C original
//! hardcodes that port). Each run starts a fresh server process, measures it through
//! /proc (Linux only) and kills it.
//!
//!     bench <workload> <runs> -- <server command...>
//!
//! Workloads:
//!   latency     2 clients, 64-byte ping-pong, round-trip time (two relays per round)
//!   throughput  1 sender, 8 receivers, 256-byte writes, sender at most 768 bytes ahead
//!               of the slowest receiver (keeps the C server below its 1024-byte buffer)
//!   fanout      Rust only: 1 sender, 63 receivers, 4 KiB writes, 256 KiB window
//!   churn       Rust only: 5 s of connect/disconnect cycles beside a live pair, then
//!               checks that the server's threads and descriptors return to baseline
//!
//! `bench serve-quiet` runs the library server without per-chunk stdout logging; it
//! separates the cost of logging from the cost of relaying.
#![forbid(unsafe_code)]

use std::io::{Read, Write};
use std::net::Shutdown;
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const ADDR: &str = "127.0.0.1:2000";

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("serve-quiet") {
        let server =
            rsocket::server::Server::bind(ADDR, rsocket::server::Config::default()).expect("bind");
        server.run();
        return;
    }
    let (workload, runs, cmd) = match args.as_slice() {
        [w, r, dash, cmd @ ..] if dash == "--" && !cmd.is_empty() => {
            (w.as_str(), r.parse::<usize>().expect("runs"), cmd.to_vec())
        }
        _ => {
            eprintln!("usage: bench latency|throughput|fanout|churn RUNS -- SERVER_CMD...");
            std::process::exit(2);
        }
    };
    let mut rows = Vec::new();
    for run in 1..=runs {
        let mut server = Server::start(&cmd);
        let metrics = match workload {
            "latency" => latency(),
            "throughput" => throughput(8, 256, 768, Duration::from_secs(5)),
            "fanout" => throughput(63, 4096, 256 << 10, Duration::from_secs(5)),
            "churn" => churn(&server),
            _ => panic!("unknown workload {workload}"),
        };
        let usage = server.finish();
        println!(
            "run {run}: {} cpu_s={:.3} peak_rss_kib={}",
            fmt(&metrics),
            usage.0,
            usage.1
        );
        rows.push((metrics, usage));
    }
    summarize(&rows);
}

type Metrics = Vec<(&'static str, f64)>;

fn fmt(m: &Metrics) -> String {
    m.iter()
        .map(|(k, v)| format!("{k}={v:.3}"))
        .collect::<Vec<_>>()
        .join(" ")
}

fn summarize(rows: &[(Metrics, (f64, u64))]) {
    let Some((first, _)) = rows.first() else {
        return;
    };
    let mut columns: Vec<(&str, Vec<f64>)> = first.iter().map(|(k, _)| (*k, Vec::new())).collect();
    columns.push(("cpu_s", Vec::new()));
    columns.push(("peak_rss_kib", Vec::new()));
    for (m, (cpu, rss)) in rows {
        for (i, (_, v)) in m.iter().enumerate() {
            columns[i].1.push(*v);
        }
        let n = columns.len();
        columns[n - 2].1.push(*cpu);
        columns[n - 1].1.push(*rss as f64);
    }
    for (name, mut values) in columns {
        values.sort_by(f64::total_cmp);
        let median = values[values.len() / 2];
        println!(
            "{name}: median={median:.3} min={:.3} max={:.3} n={}",
            values[0],
            values[values.len() - 1],
            values.len()
        );
    }
}

struct Server {
    child: Child,
    ticks_at_start: u64,
}

impl Server {
    fn start(cmd: &[String]) -> Self {
        wait_port_free();
        let child = Command::new(&cmd[0])
            .args(&cmd[1..])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn server");
        let deadline = Instant::now() + Duration::from_secs(10);
        while !port_state("0A") {
            assert!(Instant::now() < deadline, "server did not listen");
            thread::sleep(Duration::from_millis(10));
        }
        let ticks_at_start = cpu_ticks(child.id());
        Self {
            child,
            ticks_at_start,
        }
    }

    /// Server CPU seconds during the run and peak RSS, then stop it.
    fn finish(&mut self) -> (f64, u64) {
        // Clients are closed by now; let the server process the disconnects so that it,
        // not the kill, closes the connections (no TIME_WAIT on the server port).
        thread::sleep(Duration::from_millis(200));
        let pid = self.child.id();
        let ticks = cpu_ticks(pid) - self.ticks_at_start;
        let rss = status_kib(pid, "VmHWM:");
        let _ = self.child.kill();
        let _ = self.child.wait();
        (ticks as f64 / 100.0, rss)
    }
}

impl Drop for Server {
    /// Also stops the server if a workload panics.
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn port_state(state: &str) -> bool {
    let table = std::fs::read_to_string("/proc/net/tcp").unwrap();
    table.lines().skip(1).any(|l| {
        let f: Vec<&str> = l.split_whitespace().collect();
        f[1] == "0100007F:07D0" && f[3] == state
    })
}

fn wait_port_free() {
    let deadline = Instant::now() + Duration::from_secs(90);
    while port_state("0A") || port_state("06") {
        assert!(Instant::now() < deadline, "port 2000 stays busy");
        thread::sleep(Duration::from_millis(200));
    }
}

fn cpu_ticks(pid: u32) -> u64 {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let f: Vec<&str> = stat
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .collect();
    f[11].parse::<u64>().unwrap() + f[12].parse::<u64>().unwrap()
}

fn status_kib(pid: u32, key: &str) -> u64 {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    status
        .lines()
        .find_map(|l| l.strip_prefix(key))
        .and_then(|v| v.split_whitespace().next())
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn count_dir(path: String) -> usize {
    std::fs::read_dir(path).map(|d| d.count()).unwrap_or(0)
}

fn connect() -> TcpStream {
    let addr: SocketAddr = ADDR.parse().unwrap();
    let s = TcpStream::connect(addr).expect("connect");
    s.set_nodelay(true).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s
}

/// Connects receivers first, then the sender, so every receiver is registered
/// before the sender's first chunk is read (accept order is connection order).
fn connect_group(receivers: usize) -> (Vec<TcpStream>, TcpStream) {
    let rx: Vec<TcpStream> = (0..receivers).map(|_| connect()).collect();
    let tx = connect();
    (rx, tx)
}

fn latency() -> Metrics {
    let (mut rx, mut a) = connect_group(1);
    let mut b = rx.pop().unwrap();
    let msg = [b'p'; 64];
    let mut buf = [0; 64];
    let mut samples = Vec::with_capacity(5000);
    for i in 0..5500 {
        let t = Instant::now();
        a.write_all(&msg).unwrap();
        b.read_exact(&mut buf).unwrap();
        b.write_all(&msg).unwrap();
        a.read_exact(&mut buf).unwrap();
        if i >= 500 {
            samples.push(t.elapsed().as_secs_f64() * 1e6);
        }
    }
    samples.sort_by(f64::total_cmp);
    vec![
        ("rtt_p50_us", samples[samples.len() / 2]),
        ("rtt_p99_us", samples[samples.len() * 99 / 100]),
    ]
}

fn throughput(receivers: usize, write: usize, window: u64, duration: Duration) -> Metrics {
    let (rx, mut tx) = connect_group(receivers);
    let counters: Vec<Arc<AtomicU64>> = (0..receivers)
        .map(|_| Arc::new(AtomicU64::new(0)))
        .collect();
    let closers: Vec<TcpStream> = rx.iter().map(|s| s.try_clone().unwrap()).collect();
    let readers: Vec<_> = rx
        .into_iter()
        .zip(&counters)
        .map(|(mut s, c)| {
            let c = Arc::clone(c);
            thread::spawn(move || {
                let mut buf = vec![0; 65536];
                while let Ok(n) = s.read(&mut buf) {
                    if n == 0 {
                        break;
                    }
                    c.fetch_add(n as u64, Ordering::Release);
                }
            })
        })
        .collect();
    let slowest = || {
        counters
            .iter()
            .map(|c| c.load(Ordering::Acquire))
            .min()
            .unwrap()
    };
    let data: Vec<u8> = (0..write).map(|i| b'a' + (i % 26) as u8).collect();
    let start = Instant::now();
    let mut sent = 0u64;
    while start.elapsed() < duration {
        while sent - slowest() + write as u64 > window {
            thread::yield_now();
        }
        tx.write_all(&data).unwrap();
        sent += write as u64;
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while slowest() < sent {
        assert!(
            Instant::now() < deadline,
            "receivers did not get everything"
        );
        thread::yield_now();
    }
    let elapsed = start.elapsed().as_secs_f64();
    let delivered: u64 = counters.iter().map(|c| c.load(Ordering::Acquire)).sum();
    drop(tx);
    for c in closers {
        let _ = c.shutdown(Shutdown::Both);
    }
    for r in readers {
        r.join().unwrap();
    }
    vec![
        ("sent_mib_s", sent as f64 / elapsed / (1 << 20) as f64),
        (
            "delivered_mib_s",
            delivered as f64 / elapsed / (1 << 20) as f64,
        ),
        ("writes_per_s", sent as f64 / write as f64 / elapsed),
    ]
}

fn churn(server: &Server) -> Metrics {
    let pid = server.child.id();
    let (mut rx, mut tx) = connect_group(1);
    let mut observer = rx.pop().unwrap();
    let mut buf = [0; 4];
    // Once a relay has gone through, both peers and all their threads exist.
    tx.write_all(b"live").unwrap();
    observer.read_exact(&mut buf).unwrap();
    thread::sleep(Duration::from_millis(50));
    let baseline = (
        count_dir(format!("/proc/{pid}/fd")),
        count_dir(format!("/proc/{pid}/task")),
    );
    let start = Instant::now();
    let mut cycles = 0u64;
    while start.elapsed() < Duration::from_secs(5) {
        drop(connect());
        cycles += 1;
        if cycles.is_multiple_of(100) {
            // The relay between the long-lived pair keeps working during churn.
            tx.write_all(b"live").unwrap();
            observer.read_exact(&mut buf).unwrap();
            assert_eq!(&buf, b"live");
        }
    }
    let churn_end = Instant::now();
    let rate = cycles as f64 / churn_end.duration_since(start).as_secs_f64();
    let deadline = Instant::now() + Duration::from_secs(10);
    let recovered = loop {
        let now = (
            count_dir(format!("/proc/{pid}/fd")),
            count_dir(format!("/proc/{pid}/task")),
        );
        if now == baseline {
            break Instant::now();
        }
        assert!(
            Instant::now() < deadline,
            "server resources did not recover: {now:?} vs {baseline:?}"
        );
        thread::sleep(Duration::from_millis(5));
    };
    drop((tx, observer));
    vec![
        ("connections_per_s", rate),
        (
            "recovery_ms",
            recovered.duration_since(churn_end).as_secs_f64() * 1e3,
        ),
        ("baseline_fds", baseline.0 as f64),
        ("baseline_threads", baseline.1 as f64),
    ]
}
