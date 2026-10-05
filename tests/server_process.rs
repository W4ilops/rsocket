//! The server binary as a separate process: startup, resource recovery and failure
//! handling that cannot be observed from inside the test process.
#![cfg(target_os = "linux")]

mod common;

use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use common::*;

fn join(addr: std::net::SocketAddr, n: usize) -> Vec<TcpStream> {
    (0..n).map(|_| connect(addr)).collect()
}

#[test]
fn banner_reports_bound_address_and_prints_messages() {
    let (mut server, addr) = spawn_server_bin(&[], None);
    // Connections are accepted in order, so b is registered before a's first relay.
    let mut b = connect(addr);
    let mut a = connect(addr);
    a.write_all(b"alice:\x1b[2Jhi").unwrap();
    expect_next(&mut b, b"alice:\x1b[2Jhi");
    // Received chunks are printed one per line with control characters escaped.
    server.wait_stdout(b"alice:\\x1b[2Jhi\n");
    drop((a, b));
}

#[test]
fn descriptors_and_threads_return_to_baseline_after_churn() {
    let (mut server, addr) = spawn_server_bin(&[], None);
    let pid = server.pid();
    let baseline = fds_and_threads(pid);
    for round in 0..20 {
        let mut clients = join(addr, 30);
        clients[0]
            .write_all(format!("round {round}").as_bytes())
            .unwrap();
        drop(clients);
    }
    // Leave one connection reset with unread data, one half-closed.
    let mut a = connect(addr);
    let b = connect(addr);
    a.write_all(b"unread").unwrap();
    thread::sleep(Duration::from_millis(50));
    drop(b);
    a.shutdown(std::net::Shutdown::Write).unwrap();
    wait_until("fds and threads back to baseline", || {
        let now = fds_and_threads(pid);
        now == baseline
    });
    assert!(server.child.try_wait().unwrap().is_none(), "server exited");
}

#[test]
fn descriptor_limit_holds_under_churn_at_capacity() {
    // D2: a connection counts against the limit until its threads have been joined
    // and its socket closed, so continuous reconnection at the limit never holds more
    // than 2 client sockets, plus the one just accepted (3 stdio + listener + 2 + 1).
    // A violation lasts only microseconds, so this can miss one, but it cannot fail
    // when the bound holds. Threads are not counted: Linux may still list a thread for
    // a moment after it has been joined.
    let (mut server, addr) = spawn_server_bin(&["--max-clients", "2"], None);
    let pid = server.pid();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let churners: Vec<_> = (0..8)
        .map(|_| {
            let stop = std::sync::Arc::clone(&stop);
            thread::spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    if let Ok(mut s) = TcpStream::connect(addr) {
                        let _ = s.write_all(b"x");
                    }
                }
            })
        })
        .collect();
    let mut max_fds = 0;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        max_fds = max_fds.max(fds_and_threads(pid).0);
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for c in churners {
        c.join().unwrap();
    }
    assert!(max_fds <= 3 + 1 + 2 + 1, "{max_fds} descriptors");
    assert!(server.child.try_wait().unwrap().is_none(), "server exited");
}

#[test]
fn survives_relaying_to_reset_peers() {
    // F3: the C server was killed by SIGPIPE in 5 of 20 such trials.
    let (mut server, addr) = spawn_server_bin(&[], None);
    let mut a = connect(addr);
    for _ in 0..50 {
        let b = connect(addr);
        a.write_all(&[b'z'; 200]).unwrap();
        thread::sleep(Duration::from_millis(5));
        drop(b);
        for _ in 0..20 {
            if a.write_all(&[b'y'; 100]).is_err() {
                break;
            }
        }
    }
    thread::sleep(Duration::from_millis(100));
    assert!(server.child.try_wait().unwrap().is_none(), "server died");
}

#[test]
fn recovers_from_descriptor_exhaustion_without_spinning() {
    // F6: on EMFILE the C server spun on accept() and created threads until it hit
    // its limits. Here the limit is 32 descriptors: 3 stdio + 1 listener + 28 clients.
    let (mut server, addr) = spawn_server_bin(&[], Some("ulimit -n 32"));
    let pid = server.pid();
    let mut clients = join(addr, 40);
    // Let the accept loop hit EMFILE and back off.
    thread::sleep(Duration::from_millis(300));
    let (_, threads_before) = fds_and_threads(pid);
    let ticks_before = cpu_ticks(pid);
    thread::sleep(Duration::from_secs(2));
    let ticks = cpu_ticks(pid) - ticks_before;
    let (_, threads) = fds_and_threads(pid);
    assert!(
        ticks <= 20,
        "accept loop used {ticks} CPU ticks in 2 s while exhausted"
    );
    assert_eq!(threads, threads_before, "threads grew while exhausted");
    // Main and printer threads, plus a reader and a writer per client.
    assert!(
        threads <= 2 + 2 * 28,
        "{threads} threads for at most 28 clients"
    );

    // Free descriptors: the server must accept and relay again.
    clients.truncate(2);
    let deadline = Instant::now() + TIMEOUT;
    let mut x = loop {
        let mut x = connect(addr);
        x.set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        clients[1].write_all(b"ping").unwrap();
        let mut buf = [0; 4];
        if std::io::Read::read_exact(&mut x, &mut buf).is_ok() && &buf == b"ping" {
            break x;
        }
        assert!(Instant::now() < deadline, "server did not recover");
    };
    x.write_all(b"ok").unwrap();
    assert!(server.child.try_wait().unwrap().is_none(), "server died");
    server.kill();
    assert!(
        server.stderr().contains("accept failed"),
        "accept errors were not reported"
    );
}

#[test]
fn bind_failure_exits_with_error() {
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = held.local_addr().unwrap().to_string();
    let mut server = Proc::spawn({
        let mut c = Command::new(env!("CARGO_BIN_EXE_rsocket-server"));
        c.args(["--addr", &addr]);
        c
    });
    let status = server.wait();
    assert_eq!(status.code(), Some(1));
    assert!(
        server.stderr().contains(&addr),
        "error should name the address"
    );
}

#[test]
fn invalid_arguments_exit_with_usage() {
    for args in [
        &["--addr"][..],
        &["--addr", "not-an-address"],
        &["--max-clients", "0"],
        &["--bogus"],
    ] {
        let mut server = Proc::spawn({
            let mut c = Command::new(env!("CARGO_BIN_EXE_rsocket-server"));
            c.args(args);
            c
        });
        assert_eq!(server.wait().code(), Some(2), "args {args:?}");
        assert!(server.stderr().contains("usage"), "args {args:?}");
    }
}

#[test]
fn max_clients_option_limits_admission() {
    let (_server, addr) = spawn_server_bin(&["--max-clients", "2"], None);
    let _a = connect(addr);
    let _b = connect(addr);
    // Accepted after a and b, so it is the one over the limit.
    let mut c = connect(addr);
    assert!(read_to_close(&mut c).is_empty());
}

#[test]
fn blocked_stdout_does_not_stall_relaying() {
    // The server prints every chunk; if nobody reads its stdout, the pipe fills. That
    // must not stop relaying (the original blocked every relay thread on printf).
    let mut child = server_command(None, &[])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map(KillOnDrop)
        .unwrap();
    let mut stdout = BufReader::new(child.0.stdout.take().unwrap());
    let mut banner = String::new();
    stdout.read_line(&mut banner).unwrap();
    let addr = banner_addr(&banner);
    let mut rx = connect(addr);
    let mut tx = connect(addr);
    // Far more output than a pipe holds (64 KiB), in small chunks.
    let msg = [b'm'; 100];
    for _ in 0..4000 {
        tx.write_all(&msg).unwrap();
        expect_next(&mut rx, &msg);
    }
    drop(child);
    drop(stdout);
}

#[test]
fn closed_stderr_does_not_kill_the_server() {
    // With stderr's reader gone, logging an accept failure must not panic.
    let mut child = server_command(Some("ulimit -n 16"), &[])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map(KillOnDrop)
        .unwrap();
    drop(child.0.stderr.take());
    let mut stdout = BufReader::new(child.0.stdout.take().unwrap());
    let mut banner = String::new();
    stdout.read_line(&mut banner).unwrap();
    let addr = banner_addr(&banner);
    let drain = thread::spawn(move || std::io::copy(&mut stdout, &mut std::io::sink()));
    // 16 descriptors: 3 stdio + listener + 12 clients; the rest hit EMFILE.
    let clients = join(addr, 20);
    thread::sleep(Duration::from_millis(300));
    let alive = child.0.try_wait().unwrap().is_none();
    drop(clients);
    drop(child);
    let _ = drain.join();
    assert!(alive, "server died after logging to a closed stderr");
}
