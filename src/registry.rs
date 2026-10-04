//! The set of connected peers and the relay rule.
//!
//! - Peer ids are never reused, so a stale id cannot address a newer connection.
//! - A chunk is relayed only if its sender is still registered, and never to the sender.
//! - Relaying never blocks: a peer whose queue cannot take the chunk within its byte
//!   budget is removed and its handle returned, so the caller can shut its socket down.
//! - Each relay enqueues for all recipients under one lock, so every recipient sees
//!   chunks in the same relative order.
//! - Removing a peer closes its queue and discards what is still queued; its writer
//!   then stops. (The caller shuts the socket down too, so the data could not be
//!   delivered anyway.)
//!
//! Lock order: the registry lock may be held while taking a queue lock, never the
//! reverse.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

pub type Chunk = Arc<[u8]>;
pub type PeerId = u64;

/// Bytes charged per queued chunk on top of its length, so that a flood of tiny
/// chunks is bounded in memory as well (allocation header, reference counts, slot).
pub const CHUNK_OVERHEAD: usize = 64;

fn cost(chunk: &[u8]) -> usize {
    chunk.len() + CHUNK_OVERHEAD
}

/// `T` is what the caller needs to disconnect a removed peer: the server stores the
/// socket, the unit tests store plain values.
pub struct Registry<T> {
    inner: Mutex<Inner<T>>,
    queue_bytes: usize,
}

struct Inner<T> {
    next_id: PeerId,
    peers: HashMap<PeerId, Peer<T>>,
}

struct Peer<T> {
    queue: QueueCloser,
    handle: T,
}

/// Closes the queue when its peer leaves the registry, on every removal path.
struct QueueCloser(Arc<Queue>);

impl Drop for QueueCloser {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.closed = true;
        state.chunks.clear();
        state.bytes = 0;
        drop(state);
        self.0.ready.notify_all();
    }
}

/// A peer's outbound queue, bounded in bytes.
struct Queue {
    state: Mutex<QueueState>,
    ready: Condvar,
    capacity: usize,
}

#[derive(Default)]
struct QueueState {
    chunks: VecDeque<Chunk>,
    bytes: usize,
    closed: bool,
}

impl QueueState {
    fn pop(&mut self) -> Option<Chunk> {
        let chunk = self.chunks.pop_front()?;
        self.bytes -= cost(&chunk);
        Some(chunk)
    }
}

impl Queue {
    fn lock(&self) -> MutexGuard<'_, QueueState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues `chunk` unless that would exceed the byte budget.
    fn try_push(&self, chunk: &Chunk) -> bool {
        let mut state = self.lock();
        if state.bytes + cost(chunk) > self.capacity {
            return false;
        }
        state.bytes += cost(chunk);
        state.chunks.push_back(Arc::clone(chunk));
        drop(state);
        self.ready.notify_one();
        true
    }
}

/// The writer's end of a peer's outbound queue.
pub struct Outbox(Arc<Queue>);

impl Outbox {
    /// Waits for the next chunk. Returns `None` once the peer has been removed.
    pub fn pop(&self) -> Option<Chunk> {
        let state = self.0.lock();
        self.0
            .ready
            .wait_while(state, |s| s.chunks.is_empty() && !s.closed)
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
    }

    /// Like `pop` without waiting: `Err(true)` once removed, `Err(false)` if empty.
    #[cfg(test)]
    fn try_pop(&self) -> Result<Chunk, bool> {
        let mut state = self.0.lock();
        let closed = state.closed;
        state.pop().ok_or(closed)
    }
}

impl<T> Registry<T> {
    /// `queue_bytes` is the outbound budget per peer, counted with `CHUNK_OVERHEAD`.
    pub fn new(queue_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(Inner {
                next_id: 0,
                peers: HashMap::new(),
            }),
            queue_bytes,
        }
    }

    /// Registers a peer and returns its id and the writer's end of its outbound queue.
    pub fn admit(&self, handle: T) -> (PeerId, Outbox) {
        let queue = Arc::new(Queue {
            state: Mutex::default(),
            ready: Condvar::new(),
            capacity: self.queue_bytes,
        });
        let mut inner = self.lock();
        let id = inner.next_id;
        inner.next_id += 1;
        let peer = Peer {
            queue: QueueCloser(Arc::clone(&queue)),
            handle,
        };
        inner.peers.insert(id, peer);
        (id, Outbox(queue))
    }

    /// Removes a peer. Returns `None` if it was already removed.
    pub fn remove(&self, id: PeerId) -> Option<T> {
        self.lock().peers.remove(&id).map(|peer| peer.handle)
    }

    /// Queues `chunk` for every registered peer except `from` and returns the handles
    /// of peers removed because their queue was full.
    pub fn relay(&self, from: PeerId, chunk: &Chunk) -> Vec<T> {
        let mut inner = self.lock();
        if !inner.peers.contains_key(&from) {
            return Vec::new();
        }
        inner
            .peers
            .extract_if(|&id, peer| id != from && !peer.queue.0.try_push(chunk))
            .map(|(_, peer)| peer.handle)
            .collect()
    }

    pub fn remove_all(&self) -> Vec<T> {
        self.lock()
            .peers
            .drain()
            .map(|(_, peer)| peer.handle)
            .collect()
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.lock().peers.len()
    }

    // No operation can panic while the map is half-updated, so a poisoned lock
    // still guards a consistent registry.
    fn lock(&self) -> MutexGuard<'_, Inner<T>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// SplitMix64: small, deterministic, good enough to drive operation sequences.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    /// Reference model: the intended semantics written as plainly as possible. Each
    /// registered peer maps to its queue of (tag, cost) entries.
    struct Model {
        capacity: usize,
        peers: BTreeMap<PeerId, VecDeque<(u64, usize)>>,
    }

    impl Model {
        fn relay(&mut self, from: PeerId, tag: u64, len: usize) -> Vec<PeerId> {
            if !self.peers.contains_key(&from) {
                return Vec::new();
            }
            let cost = len + CHUNK_OVERHEAD;
            let mut full = Vec::new();
            for (&id, queue) in &mut self.peers {
                if id == from {
                    continue;
                }
                if queue.iter().map(|(_, c)| c).sum::<usize>() + cost > self.capacity {
                    full.push(id);
                } else {
                    queue.push_back((tag, cost));
                }
            }
            for id in &full {
                self.peers.remove(id);
            }
            full
        }
    }

    fn tag(chunk: &Chunk) -> u64 {
        u64::from_le_bytes(chunk[..8].try_into().unwrap())
    }

    fn sorted(mut v: Vec<PeerId>) -> Vec<PeerId> {
        v.sort_unstable();
        v
    }

    /// Mostly real ids (current or removed), sometimes one never issued.
    fn pick(rng: &mut Rng, issued: &BTreeMap<PeerId, Outbox>) -> PeerId {
        match issued.len() {
            0 => 1_000_000,
            n if rng.below(10) == 0 => 1_000_000 + n as u64,
            n => *issued.keys().nth(rng.below(n)).unwrap(),
        }
    }

    fn run_case(seed: u64, steps: usize) {
        let mut rng = Rng(seed);
        // Chunks cost 72..=79 bytes, so a queue holds between zero and five of them.
        let capacity = 60 + rng.below(340);
        // Handles are the peer ids themselves, so returned handles name the peers.
        let registry: Registry<PeerId> = Registry::new(capacity);
        let mut model = Model {
            capacity,
            peers: BTreeMap::new(),
        };
        // Every outbox ever issued, kept after removal to check that it reports closed.
        let mut outboxes: BTreeMap<PeerId, Outbox> = BTreeMap::new();
        let mut next_tag = 0u64;
        let mut next_id = 0;

        for step in 0..steps {
            let ctx = format!("seed={seed} step={step}");
            match rng.below(100) {
                0..=24 if model.peers.len() < 6 => {
                    let (id, outbox) = registry.admit(next_id);
                    assert_eq!(id, next_id, "{ctx}: ids are issued in order, never reused");
                    next_id += 1;
                    model.peers.insert(id, VecDeque::new());
                    outboxes.insert(id, outbox);
                }
                25..=34 => {
                    let id = pick(&mut rng, &outboxes);
                    let expected = model.peers.remove(&id).map(|_| id);
                    assert_eq!(registry.remove(id), expected, "{ctx}: remove {id}");
                }
                35..=74 => {
                    let from = pick(&mut rng, &outboxes);
                    next_tag += 1;
                    let mut bytes = next_tag.to_le_bytes().to_vec();
                    bytes.extend(std::iter::repeat_n(0xAB, rng.below(8)));
                    let expected = model.relay(from, next_tag, bytes.len());
                    let got = sorted(registry.relay(from, &bytes.into()));
                    assert_eq!(got, expected, "{ctx}: evictions relaying from {from}");
                }
                75..=97 => {
                    let id = pick(&mut rng, &outboxes);
                    let Some(outbox) = outboxes.get(&id) else {
                        continue;
                    };
                    for _ in 0..1 + rng.below(3) {
                        let got = outbox.try_pop();
                        match (got, model.peers.get_mut(&id)) {
                            (Ok(c), Some(queue)) => {
                                let want = queue.pop_front().map(|(t, _)| t);
                                assert_eq!(Some(tag(&c)), want, "{ctx}: peer {id} order");
                            }
                            (Err(false), Some(queue)) => {
                                assert!(queue.is_empty(), "{ctx}: peer {id} missed chunks")
                            }
                            (Err(true), None) => {}
                            (got, queue) => panic!(
                                "{ctx}: peer {id} got {:?}, registered: {}",
                                got.map(|c| tag(&c)),
                                queue.is_some()
                            ),
                        }
                    }
                }
                98..=99 => {
                    let got = sorted(registry.remove_all());
                    let ids: Vec<PeerId> = model.peers.keys().copied().collect();
                    assert_eq!(got, ids, "{ctx}: remove_all");
                    model.peers.clear();
                }
                _ => {}
            }
            assert_eq!(registry.len(), model.peers.len(), "{ctx}: len");
        }
    }

    #[test]
    fn registry_matches_reference_model() {
        if let Some(seed) = std::env::var("RSOCKET_SEED")
            .ok()
            .and_then(|s| s.parse().ok())
        {
            run_case(seed, 2000);
            return;
        }
        for seed in 0..300 {
            run_case(seed, 400);
        }
    }

    #[test]
    fn many_tiny_chunks_fit_within_the_byte_budget() {
        let r: Registry<()> = Registry::new(100 * (1 + CHUNK_OVERHEAD));
        let (a, _rx_a) = r.admit(());
        let (_b, rx_b) = r.admit(());
        let tiny = Chunk::from(&b"x"[..]);
        for _ in 0..100 {
            assert!(r.relay(a, &tiny).is_empty());
        }
        assert_eq!(
            r.relay(a, &tiny).len(),
            1,
            "the 101st chunk exceeds the budget"
        );
        assert!(
            matches!(rx_b.try_pop(), Err(true)),
            "removal discards the queue"
        );
    }

    #[test]
    fn pop_blocks_until_a_chunk_arrives_or_the_peer_is_removed() {
        use std::time::Duration;
        let r = Registry::<()>::new(1024);
        let (a, _rx_a) = r.admit(());
        let (b, rx_b) = r.admit(());
        let (tx, popped) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            tx.send(rx_b.pop()).unwrap();
            tx.send(rx_b.pop()).unwrap();
        });
        // The pauses let the popper block on the empty queue, so the wake-ups run.
        std::thread::sleep(Duration::from_millis(50));
        r.relay(a, &Chunk::from(&b"x"[..]));
        let timeout = Duration::from_secs(10);
        let first = popped
            .recv_timeout(timeout)
            .expect("pop not woken by a chunk");
        assert_eq!(first.as_deref(), Some(&b"x"[..]));
        std::thread::sleep(Duration::from_millis(50));
        r.remove(b);
        let second = popped
            .recv_timeout(timeout)
            .expect("pop not woken by removal");
        assert!(second.is_none());
    }
}
