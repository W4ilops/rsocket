//! Relay behavior of the server, driven through real loopback sockets.

mod common;

use std::io::{ErrorKind, Read, Write};
use std::net::Shutdown;
use std::thread;
use std::time::{Duration, Instant};

use common::*;
use rsocket::server::{Config, Server};

fn pattern(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8).collect()
}

#[test]
fn relays_to_other_clients_and_not_to_sender() {
    let server = TestServer::start(quiet_config());
    let mut a = server.join();
    let mut b = server.join();
    let mut c = server.join();
    a.write_all(b"alice:hello").unwrap();
    expect_next(&mut b, b"alice:hello");
    expect_next(&mut c, b"alice:hello");
    b.write_all(b"S").unwrap();
    // If "alice:hello" had been echoed to a, it would arrive before the sentinel.
    expect_next(&mut a, b"S");
}

#[test]
fn buffer_boundaries_are_relayed_intact() {
    // F1: the original wrote past its 1024-byte buffer for reads of 1024 bytes.
    // The relay has no backpressure (D3), so a receiver that falls behind a single
    // 1 MiB write by more than its queue plus kernel buffers is disconnected; under
    // parallel test load the reading thread can be starved that long. The queue is
    // sized for the largest payload because this test checks integrity, not D3.
    let config = Config {
        queue_bytes: 2 << 20,
        ..quiet_config()
    };
    let server = TestServer::start(config);
    let mut a = server.join();
    let mut b = server.join();
    for n in [1, 1023, 1024, 1025, 4095, 4096, 4097, 65536, 1 << 20] {
        let payload = pattern(n);
        let writer = {
            let mut a = a.try_clone().unwrap();
            let payload = payload.clone();
            thread::spawn(move || a.write_all(&payload).unwrap())
        };
        assert_eq!(read_n(&mut b, n), payload, "payload of {n} bytes");
        writer.join().unwrap();
    }
    a.write_all(b"S").unwrap();
    expect_next(&mut b, b"S");
}

#[test]
fn nul_and_invalid_utf8_are_relayed_unchanged() {
    // F12: the original truncated at the first NUL (strlen).
    let server = TestServer::start(quiet_config());
    let mut a = server.join();
    let mut b = server.join();
    let all_bytes: Vec<u8> = (0..=255u8).cycle().take(256 * 4).collect();
    a.write_all(b"ab\0cd").unwrap();
    expect_next(&mut b, b"ab\0cd");
    a.write_all(&all_bytes).unwrap();
    expect_next(&mut b, &all_bytes);
    a.write_all(b"\xff\xfe\xc3\x28").unwrap();
    expect_next(&mut b, b"\xff\xfe\xc3\x28");
}

#[test]
fn sequential_connections_beyond_original_limit() {
    // F2: the original table held 10 entries for the lifetime of the process.
    let server = TestServer::start(quiet_config());
    let mut listener = server.join();
    for i in 0..200 {
        let mut x = server.join();
        let msg = format!("msg{i}");
        x.write_all(msg.as_bytes()).unwrap();
        expect_next(&mut listener, msg.as_bytes());
        drop(x);
        server.wait_clients(1);
    }
}

#[test]
fn concurrent_clients_up_to_the_cap_all_receive() {
    let server = TestServer::start(quiet_config());
    let mut clients: Vec<_> = (0..64).map(|_| server.join()).collect();
    assert_eq!(server.handle.active_clients(), 64);
    clients[0].write_all(b"broadcast").unwrap();
    for c in &mut clients[1..] {
        expect_next(c, b"broadcast");
    }
}

#[test]
fn connections_over_the_cap_are_closed_and_slots_are_reusable() {
    let server = TestServer::start(Config {
        max_clients: 3,
        ..quiet_config()
    });
    let mut a = server.join();
    let mut b = server.join();
    let c = server.join();
    let mut extra = server.connect();
    assert!(
        read_to_close(&mut extra).is_empty(),
        "rejected connection got data"
    );
    assert_eq!(server.handle.active_clients(), 3);

    drop(c);
    server.wait_clients(2);
    let mut d = server.join();
    a.write_all(b"x").unwrap();
    expect_next(&mut b, b"x");
    expect_next(&mut d, b"x");
}

#[test]
fn fd_reuse_does_not_duplicate_or_misdeliver() {
    // F4: the original kept closed fds in its table, so a new connection that reused
    // the number received some messages twice.
    let server = TestServer::start(quiet_config());
    let mut a = server.join();
    let b = server.join();
    drop(b);
    server.wait_clients(1);
    let mut c = server.join();
    let mut d = server.join();
    a.write_all(b"msg").unwrap();
    expect_next(&mut c, b"msg");
    expect_next(&mut d, b"msg");
    d.write_all(b"S").unwrap();
    expect_next(&mut c, b"S");
    expect_next(&mut a, b"S");
}

#[test]
fn queue_overflow_disconnects_only_the_slow_client() {
    // D3: a client that stops reading is disconnected once its queue is full, while a
    // client that keeps up receives everything. Relaying has no backpressure to the
    // sender, so the sender is paced to stay within a window of what the fast client
    // has read; the window (64 KiB) is a quarter of the queue budget (256 KiB).
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let config = Config {
        queue_bytes: 64 * 4096,
        write_timeout: Duration::from_secs(30),
        ..quiet_config()
    };
    let server = TestServer::start(config);
    let mut sender = server.join();
    let mut fast = server.join();
    let mut slow = server.join();
    let total: usize = 64 << 20;
    let window = 64 << 10;
    let received = Arc::new(AtomicUsize::new(0));
    let writer = {
        let received = Arc::clone(&received);
        thread::spawn(move || {
            let block = pattern(16 << 10);
            let mut sent = 0;
            while sent < total {
                let deadline = Instant::now() + TIMEOUT;
                while sent - received.load(Ordering::Acquire) >= window {
                    assert!(Instant::now() < deadline, "fast client stopped reading");
                    thread::yield_now();
                }
                sender.write_all(&block).unwrap();
                sent += block.len();
            }
            sender
        })
    };
    let mut buf = vec![0; 1 << 16];
    let mut got = 0;
    while got < total {
        let n = fast.read(&mut buf).unwrap();
        assert!(n > 0, "fast client disconnected after {got} bytes");
        for (k, &b) in buf[..n].iter().enumerate() {
            assert_eq!(
                b,
                ((got + k) % (16 << 10) % 251) as u8,
                "corrupt at {}",
                got + k
            );
        }
        got += n;
        received.store(got, Ordering::Release);
    }
    let _sender = writer.join().unwrap();
    server.wait_clients(2);
    read_to_close(&mut slow);
}

#[test]
fn stalled_write_times_out_and_disconnects() {
    // A client whose socket takes no data for the write timeout is disconnected, while
    // a client that reads keeps receiving everything.
    let config = Config {
        queue_bytes: 256 << 20,
        write_timeout: Duration::from_millis(200),
        ..quiet_config()
    };
    let server = TestServer::start(config);
    let mut sender = server.join();
    let _stalled = server.join();
    let mut healthy = server.join();
    let reader = thread::spawn(move || {
        let mut buf = vec![0; 1 << 16];
        let mut got = 0;
        loop {
            let n = healthy.read(&mut buf).unwrap();
            assert!(n > 0, "healthy client disconnected");
            got += n;
            // The final 0xff marks the end; payload bytes are all below 251.
            if buf[n - 1] == 0xff {
                return got;
            }
        }
    });
    // 32 MiB is more than the stalled connection's socket buffers can hold, so its
    // writer blocks and times out.
    let block = pattern(1 << 16);
    let mut sent = 0;
    for _ in 0..512 {
        if server.handle.active_clients() < 3 {
            break;
        }
        sender.write_all(&block).unwrap();
        sent += block.len();
    }
    server.wait_clients(2);
    sender.write_all(&[0xff]).unwrap();
    assert_eq!(
        reader.join().unwrap(),
        sent + 1,
        "healthy client missed data"
    );
}

#[test]
fn peer_reset_during_relay_is_handled() {
    // F3: the original server died from SIGPIPE when relaying to a reset peer.
    let server = TestServer::start(quiet_config());
    let mut a = server.join();
    let mut c = server.join();
    for round in 0..20 {
        let b = server.join();
        a.write_all(&[b'z'; 200]).unwrap();
        expect_next(&mut c, &[b'z'; 200]);
        // Closing with unread data makes the kernel send RST instead of FIN.
        drop(b);
        for _ in 0..50 {
            a.write_all(&[b'y'; 100]).unwrap();
        }
        expect_next(&mut c, &[b'y'; 5000]);
        server.wait_clients(2);
        let msg = format!("round{round}");
        c.write_all(msg.as_bytes()).unwrap();
        expect_next(&mut a, msg.as_bytes());
    }
}

#[test]
fn half_closed_client_is_removed() {
    let server = TestServer::start(quiet_config());
    let _a = server.join();
    let b = server.join();
    b.shutdown(Shutdown::Write).unwrap();
    server.wait_clients(1);
}

#[test]
fn shutdown_disconnects_clients_and_stops_workers() {
    let server = TestServer::start(quiet_config());
    let mut clients: Vec<_> = (0..5).map(|_| server.join()).collect();
    // Waits for `run` to return and checks that no connection is left.
    server.stop();
    for c in &mut clients {
        read_to_close(c);
    }
}

#[test]
fn shutdown_while_clients_keep_connecting() {
    let server = TestServer::start(quiet_config());
    let addr = server.addr;
    let connecting = thread::spawn(move || {
        // Ends once `run` has returned and the listener is closed.
        let mut held = Vec::new();
        while let Ok(s) = std::net::TcpStream::connect(addr) {
            held.push(s);
            if held.len() > 100 {
                held.clear();
            }
        }
    });
    wait_until("admitted connections", || {
        server.handle.active_clients() > 0
    });
    // Waits for `run` to return and checks that no connection is left.
    server.stop();
    connecting.join().unwrap();
}

#[test]
fn port_can_be_rebound_immediately_after_shutdown() {
    // F10: the original could not rebind while its closed connections sat in TIME_WAIT.
    let server = TestServer::start(quiet_config());
    let addr = server.addr;
    let mut a = server.join();
    let mut b = server.join();
    a.write_all(b"x").unwrap();
    expect_next(&mut b, b"x");
    // Stopping first makes the server side close actively, leaving TIME_WAIT on `addr`.
    server.stop();
    read_to_close(&mut a);
    read_to_close(&mut b);
    let again = TestServer::start_on(addr, quiet_config());
    let mut c = again.join();
    let mut d = again.join();
    c.write_all(b"y").unwrap();
    expect_next(&mut d, b"y");
}

#[test]
fn bind_failure_is_reported() {
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let err = Server::bind(held.local_addr().unwrap(), quiet_config())
        .err()
        .expect("bind must fail");
    assert_eq!(err.kind(), ErrorKind::AddrInUse);
}

#[test]
fn invalid_config_is_rejected() {
    for config in [
        Config {
            max_clients: 0,
            ..quiet_config()
        },
        Config {
            write_timeout: Duration::ZERO,
            ..quiet_config()
        },
        Config {
            queue_bytes: 100,
            ..quiet_config()
        },
    ] {
        let err = Server::bind("127.0.0.1:0", config.clone())
            .err()
            .expect("must be rejected");
        assert_eq!(err.kind(), ErrorKind::InvalidInput, "{config:?}");
    }
}
