//! Interoperability with the original C programs.
//!
//! Ignored by default: it needs C binaries built outside this repository, given as
//! RSOCKET_C_SERVER and RSOCKET_C_CLIENT. The C programs hardcode 127.0.0.1:2000 (the
//! server binds 0.0.0.0, so build it with a bind wrapper that forces loopback) and
//! fully buffer stdout when it is a pipe (build both with a shim that disables stdout
//! buffering). Run with:
//!
//!     RSOCKET_C_SERVER=... RSOCKET_C_CLIENT=... cargo test --test interop -- --ignored
//!
//! The C server's known defects bound the scenarios: at most 10 connections per server
//! process, chunks under 1024 bytes, no NUL bytes, no peer resets.
#![cfg(target_os = "linux")]

mod common;

use std::net::SocketAddr;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use common::*;

const PORT_HEX: &str = "07D0";

#[derive(Clone, Copy, Debug)]
enum Impl {
    C,
    Rust,
}

fn c_bin(var: &str) -> String {
    std::env::var(var).unwrap_or_else(|_| panic!("set {var} to the C binary"))
}

/// Linux: whether 127.0.0.1:2000 is in the given TCP state (0A listen, 06 time-wait).
fn port_2000_in_state(state: &str) -> bool {
    let table = std::fs::read_to_string("/proc/net/tcp").unwrap();
    table.lines().skip(1).any(|l| {
        let f: Vec<&str> = l.split_whitespace().collect();
        f[1] == format!("0100007F:{PORT_HEX}") && f[3] == state
    })
}

fn start_server(kind: Impl) -> Proc {
    let deadline = Instant::now() + Duration::from_secs(70);
    // A TIME_WAIT left by the C server (killed with a client connected) blocks even a
    // SO_REUSEADDR bind, because Linux requires both sockets to have set it.
    while port_2000_in_state("06") || port_2000_in_state("0A") {
        assert!(Instant::now() < deadline, "127.0.0.1:2000 stays busy");
        thread::sleep(Duration::from_millis(200));
    }
    let mut p = match kind {
        Impl::C => Proc::spawn(Command::new(c_bin("RSOCKET_C_SERVER"))),
        Impl::Rust => {
            let mut c = Command::new(env!("CARGO_BIN_EXE_rsocket-server"));
            c.args(["--addr", "127.0.0.1:2000"]);
            Proc::spawn(c)
        }
    };
    let deadline = Instant::now() + TIMEOUT;
    while !p.poll_stdout(b"socket was bound successfully", Duration::from_millis(100)) {
        if let Some(status) = p.child.try_wait().unwrap() {
            panic!("{kind:?} server exited ({status}): {}", p.stderr());
        }
        assert!(Instant::now() < deadline, "{kind:?} server did not start");
    }
    wait_until("listener on 127.0.0.1:2000", || port_2000_in_state("0A"));
    p
}

fn start_client(kind: Impl) -> Proc {
    let mut p = match kind {
        Impl::C => Proc::spawn(Command::new(c_bin("RSOCKET_C_CLIENT"))),
        // No arguments: the default target must be the original's 127.0.0.1:2000.
        Impl::Rust => Proc::spawn(Command::new(env!("CARGO_BIN_EXE_rsocket-client"))),
    };
    p.wait_stdout(b"connection was successful\n");
    p
}

fn addr() -> SocketAddr {
    "127.0.0.1:2000".parse().unwrap()
}

/// Two clients chat through a server; a raw observer checks the exact wire bytes.
fn chat(server_kind: Impl, a_kind: Impl, b_kind: Impl) {
    let case = format!("server={server_kind:?} a={a_kind:?} b={b_kind:?}");
    eprintln!("interop: {case}");
    let mut server = start_server(server_kind);
    // Accept order is connection order, so each later client relays only after the
    // earlier ones are registered.
    let mut observer = connect(addr());
    let mut b = start_client(b_kind);
    let mut a = start_client(a_kind);

    a.send(b"alice\nhello from a\n");
    expect_next(&mut observer, b"alice:hello from a");
    b.wait_stdout(b"Response was alice:hello from a\n ");

    b.send(b"bob\nhi: there\n\n");
    expect_next(&mut observer, b"bob:hi: there");
    expect_next(&mut observer, b"bob:");
    // No framing: the two lines may arrive as one chunk, printed as one response.
    a.wait_stdout(b"Response was bob:hi: there");

    a.send(b"exit\n");
    b.send(b"exit\n");
    assert!(a.wait().success(), "{case}: a exit status");
    assert!(b.wait().success(), "{case}: b exit status");
    // The server prints each chunk it reads followed by a newline; with the newlines
    // removed, its output after the banner is exactly the relayed stream.
    let out = String::from_utf8_lossy(server.wait_stdout(b"bob:\n")).into_owned();
    let (_, chunks) = out.split_once('\n').unwrap();
    assert_eq!(
        chunks.replace('\n', ""),
        "alice:hello from abob:hi: therebob:",
        "{case}"
    );
    // Clients close before the server so that TIME_WAIT is not left on port 2000.
    drop(observer);
    thread::sleep(Duration::from_millis(100));
    server.kill();
}

fn rust_client_notices_c_server_exit() {
    let mut server = start_server(Impl::C);
    let mut c = start_client(Impl::Rust);
    c.send(b"alice\n");
    c.wait_stdout(b"type and we will send");
    server.kill();
    assert_eq!(c.wait().code(), Some(1));
    assert!(c.stderr().contains("server closed the connection"));
}

#[test]
#[ignore = "needs RSOCKET_C_SERVER and RSOCKET_C_CLIENT"]
fn c_and_rust_interoperate() {
    // C server first: it cannot bind while a Rust server's closed connections sit in
    // TIME_WAIT on port 2000 (the C server sets no SO_REUSEADDR).
    for server in [Impl::C, Impl::Rust] {
        for (a, b) in [
            (Impl::C, Impl::C),
            (Impl::Rust, Impl::Rust),
            (Impl::C, Impl::Rust),
        ] {
            chat(server, a, b);
        }
        if let Impl::C = server {
            rust_client_notices_c_server_exit();
        }
    }
}
