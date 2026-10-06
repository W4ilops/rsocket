//! Model-based relay test over real sockets, driven by deterministic seeds.
//!
//! Semantics under test:
//! - A client is a member from the moment the server registers it until it leaves.
//!   A chunk goes to the members registered when the server *reads* it, which may be
//!   later than when the client wrote it. Membership changes therefore happen only
//!   after quiescence: every byte of the previous epoch has been delivered. A
//!   receive-only observer that is always a member makes that visible even when no
//!   other member could receive a sender's bytes.
//! - Within an epoch several members send concurrently, in writes of random size.
//!   TCP read boundaries and the interleaving of different senders are not part of
//!   the contract; per-sender byte order is. Each byte encodes its sender's slot in
//!   the top 3 bits and a per-connection counter below, which lets a receiver split
//!   the raw stream by sender.
//! - A healthy member receives, per other member, exactly the bytes that member sent
//!   during the epoch: nothing missing, duplicated, reordered or from itself.
//! - An optional slow client never reads. It may be disconnected when its queue is
//!   full (D3); whatever it did receive is, per sender, a prefix of what was sent.
//!   Burst epochs send 1 MiB from one member, paced to stay within 16 KiB of every
//!   healthy receiver; with a 32 KiB queue budget a healthy member then never
//!   overflows, while the slow client does once its socket buffers are full.
//!
//! Set RSOCKET_SEED to rerun a single seed.

mod common;

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use common::*;
use rsocket::server::Config;

/// Slots 0..7 are regular members; slot 7 is the observer, which never sends.
const SLOTS: u8 = 7;
const OBSERVER: u8 = 7;
const QUEUE_BYTES: usize = 32 << 10;
const BURST: usize = 1 << 20;
const BURST_WINDOW: usize = 16 << 10;

struct Member {
    stream: TcpStream,
    received: Arc<Received>,
    reader: thread::JoinHandle<()>,
    /// Next counter value for this connection's own bytes.
    sent: usize,
    /// Bytes already checked.
    checked: usize,
}

/// Bytes a member's reader thread has received; `len` lets pacing poll without locking.
#[derive(Default)]
struct Received {
    bytes: Mutex<Vec<u8>>,
    len: AtomicUsize,
}

impl Received {
    fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    fn since(&self, from: usize) -> Vec<u8> {
        self.bytes.lock().unwrap()[from..].to_vec()
    }
}

fn spawn_reader(stream: &TcpStream) -> (Arc<Received>, thread::JoinHandle<()>) {
    let received = Arc::new(Received::default());
    let mut s = stream.try_clone().unwrap();
    let sink = Arc::clone(&received);
    let reader = thread::spawn(move || {
        let mut buf = [0; 8192];
        while let Ok(n) = s.read(&mut buf) {
            if n == 0 {
                break;
            }
            let mut bytes = sink.bytes.lock().unwrap();
            bytes.extend_from_slice(&buf[..n]);
            sink.len.store(bytes.len(), Ordering::Release);
        }
    });
    (received, reader)
}

fn encode(slot: u8, counter: usize) -> u8 {
    (slot << 5) | (counter % 32) as u8
}

/// Splits received bytes by sender slot.
fn split(bytes: &[u8]) -> BTreeMap<u8, Vec<u8>> {
    let mut by_slot: BTreeMap<u8, Vec<u8>> = BTreeMap::new();
    for &b in bytes {
        by_slot.entry(b >> 5).or_default().push(b);
    }
    by_slot
}

type Slow = Option<(TcpStream, BTreeMap<u8, Vec<u8>>)>;

/// Each `(slot, sizes)` member sends writes of those sizes, concurrently with the
/// others; then every member must have received exactly the others' bytes.
fn epoch(
    ctx: &str,
    members: &mut BTreeMap<u8, Member>,
    slow: &mut Slow,
    plan: Vec<(u8, Vec<usize>)>,
) {
    let mut expected: BTreeMap<u8, Vec<u8>> = BTreeMap::new();
    let mut writers = Vec::new();
    for (slot, sizes) in plan {
        let m = members.get_mut(&slot).unwrap();
        let n: usize = sizes.iter().sum();
        let data: Vec<u8> = (0..n).map(|k| encode(slot, m.sent + k)).collect();
        m.sent += n;
        expected.insert(slot, data.clone());
        let mut s = m.stream.try_clone().unwrap();
        writers.push(thread::spawn(move || {
            let mut off = 0;
            for size in sizes {
                s.write_all(&data[off..off + size]).unwrap();
                off += size;
            }
        }));
    }
    for w in writers {
        w.join().unwrap();
    }
    if let Some((_, slow_expected)) = slow {
        for (slot, data) in &expected {
            slow_expected
                .entry(*slot)
                .or_default()
                .extend_from_slice(data);
        }
    }
    for (&slot, m) in members {
        let want: usize = expected
            .iter()
            .filter(|(s, _)| **s != slot)
            .map(|(_, d)| d.len())
            .sum();
        wait_until(&format!("{ctx}: slot {slot} receives {want} bytes"), || {
            m.received.len() >= m.checked + want
        });
        let got = m.received.since(m.checked);
        assert_eq!(got.len(), want, "{ctx}: slot {slot} received extra bytes");
        let by_slot = split(&got);
        assert!(
            !by_slot.contains_key(&slot),
            "{ctx}: slot {slot} got its own bytes"
        );
        for (from, data) in &by_slot {
            assert_eq!(
                Some(data),
                expected.get(from),
                "{ctx}: slot {slot} bytes from slot {from} wrong, missing or reordered"
            );
        }
        m.checked += want;
    }
}

/// Returns whether the slow client (if any) was disconnected.
fn run_case(seed: u64, steps: usize) -> bool {
    let mut rng = Rng(seed);
    let with_slow = rng.below(2) == 0;
    // Without a practical write timeout, the slow client can only be disconnected by
    // queue overflow during a burst, which completes within that epoch; the expected
    // registry size is then exact at every step.
    let config = Config {
        queue_bytes: QUEUE_BYTES,
        write_timeout: std::time::Duration::from_secs(3600),
        ..quiet_config()
    };
    let server = TestServer::start(config);
    let mut members: BTreeMap<u8, Member> = BTreeMap::new();
    let mut slow: Slow = None;
    let mut slow_evicted = false;
    if with_slow {
        slow = Some((server.join(), BTreeMap::new()));
    }
    let observer = server.join();
    let (received, reader) = spawn_reader(&observer);
    members.insert(
        OBSERVER,
        Member {
            stream: observer,
            received,
            reader,
            sent: 0,
            checked: 0,
        },
    );

    for step in 0..steps {
        let ctx = format!("seed={seed} step={step} (rerun with RSOCKET_SEED={seed})");
        let burst = slow.is_some() && rng.below(12) == 0;
        match if burst { 99 } else { rng.below(10) } {
            0..=2 if members.len() <= usize::from(SLOTS) => {
                let free: Vec<u8> = (0..SLOTS).filter(|s| !members.contains_key(s)).collect();
                let slot = free[rng.below(free.len())];
                let stream = server.connect();
                let (received, reader) = spawn_reader(&stream);
                members.insert(
                    slot,
                    Member {
                        stream,
                        received,
                        reader,
                        sent: 0,
                        checked: 0,
                    },
                );
                // Once the others have its first byte, the server has registered it
                // (it registers a connection before reading from it).
                epoch(&ctx, &mut members, &mut slow, vec![(slot, vec![1])]);
            }
            3 if members.len() > 2 => {
                let slots: Vec<u8> = members.keys().copied().filter(|&s| s != OBSERVER).collect();
                let slot = slots[rng.below(slots.len())];
                let m = members.remove(&slot).unwrap();
                m.stream.shutdown(Shutdown::Both).unwrap();
                m.reader.join().unwrap();
            }
            99 => {
                let senders: Vec<u8> = members.keys().copied().filter(|&s| s != OBSERVER).collect();
                let Some(&slot) = senders.get(rng.below(senders.len().max(1))) else {
                    continue;
                };
                let m = &members[&slot];
                let data: Vec<u8> = (0..BURST).map(|k| encode(slot, m.sent + k)).collect();
                let receivers: Vec<(u8, Arc<Received>, usize)> = members
                    .iter()
                    .filter(|(s, _)| **s != slot)
                    .map(|(s, m)| (*s, Arc::clone(&m.received), m.checked))
                    .collect();
                let mut stream = m.stream.try_clone().unwrap();
                let mut off = 0;
                while off < BURST {
                    let behind = |r: &(u8, Arc<Received>, usize)| off - (r.1.len() - r.2);
                    let deadline = std::time::Instant::now() + TIMEOUT;
                    while !receivers.iter().all(|r| behind(r) < BURST_WINDOW) {
                        assert!(
                            std::time::Instant::now() < deadline,
                            "{ctx}: burst pacing stalled"
                        );
                        thread::yield_now();
                    }
                    let size = (1 + rng.below(BURST_WINDOW / 2)).min(BURST - off);
                    stream.write_all(&data[off..off + size]).unwrap();
                    off += size;
                }
                for (s, received, checked) in &receivers {
                    wait_until(&format!("{ctx}: slot {s} receives burst"), || {
                        received.len() >= checked + BURST
                    });
                    let got = received.since(*checked);
                    assert!(got == data, "{ctx}: slot {s} burst from {slot} corrupted");
                }
                for (s, _, _) in &receivers {
                    members.get_mut(s).unwrap().checked += BURST;
                }
                members.get_mut(&slot).unwrap().sent += BURST;
                if let Some((_, slow_expected)) = &mut slow {
                    slow_expected
                        .entry(slot)
                        .or_default()
                        .extend_from_slice(&data);
                }
            }
            _ => {
                // Concurrent traffic from a random subset of members, in random writes.
                let mut plan = Vec::new();
                for &slot in members.keys() {
                    if slot == OBSERVER || rng.below(3) == 0 {
                        continue;
                    }
                    let mut left = rng.below(3000);
                    let mut sizes = Vec::new();
                    while left > 0 {
                        let size = (1 + rng.below(400)).min(left);
                        sizes.push(size);
                        left -= size;
                    }
                    plan.push((slot, sizes));
                }
                epoch(&ctx, &mut members, &mut slow, plan);
            }
        }
        // Departures are processed when the server reads EOF, so wait for convergence.
        // The slow client may have been disconnected at any relay since it was last
        // seen; its slot is freed shortly after. Once the count shows it gone, it stays
        // gone, because nothing else frees a slot here.
        let n = members.len();
        let slow_may_be_present = slow.is_some() && !slow_evicted;
        let mut active = 0;
        wait_until(&format!("{ctx}: {n} clients besides the slow one"), || {
            active = server.handle.active_clients();
            active == n || (slow_may_be_present && active == n + 1)
        });
        slow_evicted |= slow_may_be_present && active == n;
    }

    if let Some((mut s, sent)) = slow.take() {
        // Whatever the slow client received must be a per-sender prefix. Read what is
        // buffered, then close.
        s.set_read_timeout(Some(std::time::Duration::from_millis(200)))
            .unwrap();
        let mut got = Vec::new();
        let mut buf = [0; 65536];
        while let Ok(n) = s.read(&mut buf) {
            if n == 0 {
                break;
            }
            got.extend_from_slice(&buf[..n]);
        }
        for (from, data) in split(&got) {
            // Each epoch's bytes for a slot come from one connection, in epoch order,
            // so even with slot reuse the projection is a prefix of the concatenation.
            let all = sent.get(&from).map(Vec::as_slice).unwrap_or_default();
            assert!(
                all.starts_with(&data),
                "seed={seed}: slow client bytes from {from} not a prefix"
            );
        }
    }
    for (_, m) in members {
        m.stream.shutdown(Shutdown::Both).unwrap();
        m.reader.join().unwrap();
    }
    server.wait_clients(0);
    slow_evicted
}

#[test]
fn relay_matches_model_over_random_schedules() {
    if let Some(seed) = std::env::var("RSOCKET_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        run_case(seed, 60);
        return;
    }
    let evictions = (0..12).filter(|&seed| run_case(seed, 40)).count();
    assert!(evictions > 0, "no seed exercised slow-client disconnection");
}
