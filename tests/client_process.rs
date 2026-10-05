//! The client binary against an in-process server.

mod common;

use std::io::Write;
use std::process::Command;

use common::*;
use rsocket::server::Config;

fn client(addr: std::net::SocketAddr, extra: &[&str]) -> Proc {
    let mut c = Command::new(env!("CARGO_BIN_EXE_rsocket-client"));
    c.args(["--addr", &addr.to_string()]).args(extra);
    Proc::spawn(c)
}

/// Starts a client and waits until the server has admitted it.
fn joined_client(server: &TestServer, extra: &[&str]) -> Proc {
    let before = server.handle.active_clients();
    let p = client(server.addr, extra);
    wait_until("client admission", || {
        server.handle.active_clients() > before
    });
    p
}

#[test]
fn chat_session_preserves_original_interaction() {
    let server = TestServer::start(quiet_config());
    let mut peer = server.join();
    let mut c = joined_client(&server, &[]);
    c.send(b"alice\nhello\n\nwith:colon\r\n");
    expect_next(&mut peer, b"alice:hello");
    expect_next(&mut peer, b"alice:");
    expect_next(&mut peer, b"alice:with:colon");
    peer.write_all(b"bob:hi").unwrap();
    c.wait_stdout(b"Response was bob:hi\n ");
    c.send(b"exit\n");
    assert!(c.wait().success());
    let out = String::from_utf8(c.stdout_all()).unwrap();
    assert!(
        out.starts_with(
            "connection was successful\nplease enter your name?\ntype and we will send(type exit)...\n"
        ),
        "{out:?}"
    );
    assert!(out.contains("Response was bob:hi\n "), "{out:?}");
}

#[test]
fn exit_command_sends_nothing() {
    let server = TestServer::start(quiet_config());
    let mut peer = server.join();
    let mut other = server.join();
    let mut c = joined_client(&server, &[]);
    c.send(b"alice\nexit\n");
    assert!(c.wait().success());
    server.wait_clients(2);
    // Anything the client sent was relayed before it was removed, so before "S".
    other.write_all(b"S").unwrap();
    expect_next(&mut peer, b"S");
}

#[test]
fn stdin_eof_sends_last_line_and_exits() {
    // F8: the original wrote before its line buffer on EOF and then spun at 100% CPU.
    let server = TestServer::start(quiet_config());
    let mut peer = server.join();
    let mut c = joined_client(&server, &[]);
    c.send(b"alice\nno newline");
    c.close_stdin();
    assert!(c.wait().success());
    expect_next(&mut peer, b"alice:no newline");
}

#[test]
fn stdin_eof_before_name_exits_without_sending() {
    let server = TestServer::start(quiet_config());
    let mut peer = server.join();
    let mut other = server.join();
    let mut c = joined_client(&server, &[]);
    c.close_stdin();
    assert!(c.wait().success());
    server.wait_clients(2);
    other.write_all(b"S").unwrap();
    expect_next(&mut peer, b"S");
}

#[test]
fn long_line_is_sent_whole() {
    // F7: the original overflowed a 1024-byte stack buffer for long lines.
    let config = Config {
        queue_bytes: 2 << 20,
        ..quiet_config()
    };
    let server = TestServer::start(config);
    let mut peer = server.join();
    let mut c = joined_client(&server, &[]);
    let line = vec![b'L'; 1 << 20];
    let mut input = b"alice\n".to_vec();
    input.extend_from_slice(&line);
    input.push(b'\n');
    let writer = {
        let mut stdin = c.child.stdin.take().unwrap();
        std::thread::spawn(move || stdin.write_all(&input).map(|()| stdin))
    };
    let got = read_n(&mut peer, 6 + line.len());
    assert!(got.starts_with(b"alice:") && got[6..] == line[..]);
    drop(writer.join().unwrap());
    assert!(c.wait().success());
}

#[test]
fn input_bytes_are_sent_verbatim() {
    let server = TestServer::start(quiet_config());
    let mut peer = server.join();
    let mut c = joined_client(&server, &[]);
    c.send(b"n\xffm\nnul\x00inside \xc3\x28 esc\x1b[2J\n");
    expect_next(&mut peer, b"n\xffm:nul\x00inside \xc3\x28 esc\x1b[2J");
    c.close_stdin();
    assert!(c.wait().success());
}

#[test]
fn received_control_characters_are_escaped_unless_raw() {
    let server = TestServer::start(quiet_config());
    let mut peer = server.join();
    let mut escaped = joined_client(&server, &[]);
    let mut raw = joined_client(&server, &["--raw"]);
    peer.write_all(b"bob:\x1b[2J\xff").unwrap();
    escaped.wait_stdout(b"Response was bob:\\x1b[2J\\xff\n ");
    raw.wait_stdout(b"Response was bob:\x1b[2J\xff\n ");
}

#[test]
fn server_shutdown_ends_client_waiting_on_stdin() {
    // D5: the client notices the disconnect even though stdin is open and idle.
    let server = TestServer::start(quiet_config());
    let mut c = joined_client(&server, &[]);
    c.send(b"alice\n");
    server.stop();
    assert_eq!(c.wait().code(), Some(1));
    assert!(c.stderr().contains("server closed the connection"));
}

#[test]
fn rejected_connection_is_reported() {
    let server = TestServer::start(Config {
        max_clients: 1,
        ..quiet_config()
    });
    let _peer = server.join();
    let mut c = client(server.addr, &[]);
    assert_eq!(c.wait().code(), Some(1));
    assert!(c.stderr().contains("server closed the connection"));
}

#[test]
fn connection_failure_is_reported() {
    // F9: the original ignored connect() errors, spun in its receive thread and was
    // killed by SIGPIPE on the first line.
    let port = unused_port();
    let mut c = client(format!("127.0.0.1:{port}").parse().unwrap(), &[]);
    assert_eq!(c.wait().code(), Some(1));
    assert!(c.stderr().contains("cannot connect"));
    let out = c.stdout_all();
    assert!(out.is_empty(), "no prompts after a failed connect: {out:?}");
}

#[test]
fn invalid_arguments_exit_with_usage() {
    for args in [&["--addr"][..], &["--addr", "localhost"], &["--bogus"]] {
        let mut c = Proc::spawn({
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_rsocket-client"));
            cmd.args(args);
            cmd
        });
        assert_eq!(c.wait().code(), Some(2), "args {args:?}");
        assert!(c.stderr().contains("usage"));
    }
}
