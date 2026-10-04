//! Helpers shared by the integration tests. Every blocking operation has a deadline,
//! and every server or process a test starts is stopped when its owner is dropped.
#![allow(dead_code)]

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use rsocket::server::{Config, Server, ServerHandle};

pub const TIMEOUT: Duration = Duration::from_secs(10);

pub fn quiet_config() -> Config {
    Config {
        print_messages: false,
        ..Config::default()
    }
}

/// An in-process server on an ephemeral loopback port.
pub struct TestServer {
    pub addr: SocketAddr,
    pub handle: ServerHandle,
    done: Option<mpsc::Receiver<()>>,
}

impl TestServer {
    pub fn start(config: Config) -> Self {
        Self::start_on("127.0.0.1:0".parse().unwrap(), config)
    }

    pub fn start_on(addr: SocketAddr, config: Config) -> Self {
        let server = Server::bind(addr, config).expect("bind test server");
        let addr = server.local_addr().unwrap();
        let handle = server.handle().unwrap();
        let (tx, done) = mpsc::channel();
        thread::spawn(move || {
            server.run();
            let _ = tx.send(());
        });
        Self {
            addr,
            handle,
            done: Some(done),
        }
    }

    /// Shuts the server down and waits for `run` to return with every client gone.
    pub fn stop(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        let Some(done) = self.done.take() else { return };
        self.handle.shutdown();
        done.recv_timeout(TIMEOUT)
            .expect("server did not stop in time");
        assert_eq!(
            self.handle.active_clients(),
            0,
            "connections left after run returned"
        );
    }

    pub fn connect(&self) -> TcpStream {
        connect(self.addr)
    }

    /// Connects and waits until the server has admitted the connection.
    pub fn join(&self) -> TcpStream {
        let before = self.handle.active_clients();
        let s = self.connect();
        wait_until("admission", || self.handle.active_clients() > before);
        s
    }

    pub fn wait_clients(&self, n: usize) {
        wait_until(&format!("{n} active clients"), || {
            self.handle.active_clients() == n
        });
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if !thread::panicking() {
            self.stop_inner();
        } else if self.done.is_some() {
            self.handle.shutdown();
        }
    }
}

pub fn connect(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect_timeout(&addr, TIMEOUT).expect("connect");
    s.set_read_timeout(Some(TIMEOUT)).unwrap();
    s.set_write_timeout(Some(TIMEOUT)).unwrap();
    s
}

pub fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + TIMEOUT;
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(2));
    }
}

pub fn read_n(s: &mut TcpStream, n: usize) -> Vec<u8> {
    let mut buf = vec![0; n];
    s.read_exact(&mut buf)
        .unwrap_or_else(|e| panic!("reading {n} bytes: {e}"));
    buf
}

/// Reads until EOF or a connection error; panics if the peer stays open.
pub fn read_to_close(s: &mut TcpStream) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = [0; 65536];
    loop {
        match s.read(&mut buf) {
            Ok(0) => return out,
            Ok(n) => out.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                panic!("connection was not closed: {e}")
            }
            Err(_) => return out,
        }
    }
}

/// Asserts that the next bytes on `s` are exactly `expected`. Combined with a
/// sentinel sent after the bytes under test, this detects duplicates and self-delivery
/// without sleeping: the server enqueues relayed chunks for all recipients in one
/// global order, so anything wrongly delivered earlier would arrive before the sentinel.
pub fn expect_next(s: &mut TcpStream, expected: &[u8]) {
    let got = read_n(s, expected.len());
    assert_eq!(got, expected, "unexpected bytes");
}

/// A port on which nothing listens: bound, then released. Another process could take
/// it in between, which is unlikely.
pub fn unused_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// SplitMix64, for reproducible pseudo-random test inputs.
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

/// A server or client binary run as a child process, killed when dropped. Its stdout
/// and stderr are drained continuously, so the child never blocks on a full pipe.
pub struct Proc {
    pub child: Child,
    stdout_rx: mpsc::Receiver<Vec<u8>>,
    stdout: Vec<u8>,
    stderr_rx: mpsc::Receiver<Vec<u8>>,
}

fn drain<R: Read + Send + 'static>(mut r: R, chunks: bool) -> mpsc::Receiver<Vec<u8>> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let mut all = Vec::new();
        let mut buf = [0; 8192];
        loop {
            match r.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) if chunks => {
                    if tx.send(buf[..n].to_vec()).is_err() {
                        return;
                    }
                }
                Ok(n) => all.extend_from_slice(&buf[..n]),
            }
        }
        if !chunks {
            let _ = tx.send(all);
        }
    });
    rx
}

impl Proc {
    pub fn spawn(mut cmd: Command) -> Self {
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn binary");
        let stdout_rx = drain(child.stdout.take().unwrap(), true);
        let stderr_rx = drain(child.stderr.take().unwrap(), false);
        Self {
            child,
            stdout_rx,
            stdout: Vec::new(),
            stderr_rx,
        }
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn stdin(&mut self) -> &mut std::process::ChildStdin {
        self.child.stdin.as_mut().expect("stdin open")
    }

    pub fn send(&mut self, bytes: &[u8]) {
        self.stdin().write_all(bytes).unwrap();
        self.stdin().flush().unwrap();
    }

    pub fn close_stdin(&mut self) {
        drop(self.child.stdin.take());
    }

    /// Whether stdout contains `needle` within `within`.
    pub fn poll_stdout(&mut self, needle: &[u8], within: Duration) -> bool {
        let deadline = Instant::now() + within;
        loop {
            if self.stdout.windows(needle.len()).any(|w| w == needle) {
                return true;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            match self.stdout_rx.recv_timeout(left) {
                Ok(chunk) => self.stdout.extend_from_slice(&chunk),
                Err(_) => return false,
            }
        }
    }

    /// Waits until stdout so far contains `needle` and returns everything read so far.
    pub fn wait_stdout(&mut self, needle: &[u8]) -> &[u8] {
        assert!(
            self.poll_stdout(needle, TIMEOUT),
            "stdout never contained {:?}; got {:?}",
            String::from_utf8_lossy(needle),
            String::from_utf8_lossy(&self.stdout)
        );
        &self.stdout
    }

    /// All stdout up to EOF; call after the process has exited or been killed.
    pub fn stdout_all(&mut self) -> Vec<u8> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.stdout_rx.recv_timeout(left) {
                Ok(chunk) => self.stdout.extend_from_slice(&chunk),
                Err(mpsc::RecvTimeoutError::Disconnected) => return self.stdout.clone(),
                Err(mpsc::RecvTimeoutError::Timeout) => panic!("stdout not closed"),
            }
        }
    }

    /// Waits for exit within `TIMEOUT`; panics (after killing the child) otherwise.
    pub fn wait(&mut self) -> std::process::ExitStatus {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            if Instant::now() > deadline {
                let _ = self.child.kill();
                let _ = self.child.wait();
                panic!("process {} did not exit in time", self.pid());
            }
            thread::sleep(Duration::from_millis(5));
        }
    }

    pub fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    pub fn stderr(&self) -> String {
        String::from_utf8_lossy(&self.stderr_rx.recv_timeout(TIMEOUT).unwrap_or_default())
            .into_owned()
    }
}

/// Kills the child when dropped, so a failing test does not leave it running.
pub struct KillOnDrop(pub Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

/// The server binary on an ephemeral loopback port. With `limits`, it runs through
/// `sh -c "<limits>; exec server ..."`, so that `ulimit` applies to the server itself.
pub fn server_command(limits: Option<&str>, extra: &[&str]) -> Command {
    let bin = env!("CARGO_BIN_EXE_rsocket-server");
    let mut c = match limits {
        None => Command::new(bin),
        Some(limits) => {
            let mut c = Command::new("/bin/sh");
            c.arg("-c")
                .arg(format!("{limits}; exec \"$0\" \"$@\""))
                .arg(bin);
            c
        }
    };
    c.args(["--addr", "127.0.0.1:0"]).args(extra);
    c
}

/// The address in the server's `socket was bound successfully on ADDR` banner.
pub fn banner_addr(banner: &str) -> SocketAddr {
    banner
        .trim()
        .rsplit(' ')
        .next()
        .and_then(|a| a.parse().ok())
        .unwrap_or_else(|| panic!("unexpected server banner {banner:?}"))
}

/// Starts the server binary and returns it with the address it reported.
pub fn spawn_server_bin(extra: &[&str], limits: Option<&str>) -> (Proc, SocketAddr) {
    let mut proc = Proc::spawn(server_command(limits, extra));
    let out = proc.wait_stdout(b"\n");
    let banner = String::from_utf8_lossy(out).into_owned();
    let addr = banner_addr(banner.lines().next().unwrap());
    (proc, addr)
}

/// Linux: number of open file descriptors and threads of a process.
pub fn fds_and_threads(pid: u32) -> (usize, usize) {
    let fds = std::fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .count();
    let threads = std::fs::read_dir(format!("/proc/{pid}/task"))
        .unwrap()
        .count();
    (fds, threads)
}

/// Linux: user + system CPU time of a process, in clock ticks.
pub fn cpu_ticks(pid: u32) -> u64 {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .collect();
    fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap()
}
