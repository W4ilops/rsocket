//! TCP relay server.
//!
//! Each connection is served by a reader thread, which relays every chunk it reads to
//! the other clients, and a writer thread, which drains the connection's bounded
//! outbound queue into the socket. Relaying only enqueues, so no socket I/O happens
//! under the registry lock and a slow client cannot stall the others.
//!
//! Connection lifecycle: the accept loop starts the reader, which owns the connection
//! and starts the writer. When reading ends, for any reason, the reader removes the
//! client from the registry, which closes its queue, and shuts the socket down, which
//! ends a write in progress. It then joins the writer and reports that it has ended. A
//! writer that fails first shuts the socket down, which ends the reader's read.
//!
//! Resource bounds: the accept loop keeps the reader of every admitted connection and,
//! before admitting another, joins the readers that have reported. A connection thus
//! counts against `max_clients` until both of its threads have exited and its socket
//! is closed, so there are never more than `max_clients` connections or
//! `2 * max_clients` connection threads, also under continuous reconnection. Only the
//! accept loop admits connections, so the check cannot race.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{
    IpAddr, Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, SyncSender, channel, sync_channel};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::display::Renderer;
use crate::registry::{CHUNK_OVERHEAD, Chunk, Outbox, PeerId, Registry};

/// Largest chunk read from a client and relayed as one unit.
const READ_CHUNK: usize = 4096;

/// Connection threads need little stack: buffers live on the heap or are small.
const WORKER_STACK: usize = 256 * 1024;

/// Printed lines waiting for stdout. Each is at most about 16 KiB (a 4 KiB chunk with
/// every byte escaped), so the backlog stays under 4 MiB.
const PRINT_BACKLOG: usize = 256;

const ACCEPT_BACKOFF_MIN: Duration = Duration::from_millis(10);
const ACCEPT_BACKOFF_MAX: Duration = Duration::from_secs(1);

#[derive(Debug, Clone)]
pub struct Config {
    /// Maximum number of simultaneously connected clients. Further connections are
    /// accepted and closed immediately.
    pub max_clients: usize,
    /// Bytes that may wait in one client's outbound queue, each chunk counted with
    /// 64 bytes of overhead. A client that falls further behind is disconnected. Must
    /// hold at least one full 4 KiB read.
    pub queue_bytes: usize,
    /// A write to a client that makes no progress for this long disconnects it.
    pub write_timeout: Duration,
    /// Print every received chunk to stdout, as the original server did. Printing never
    /// delays relaying: if stdout cannot keep up, lines are skipped and counted.
    pub print_messages: bool,
    /// Print received bytes without escaping control characters.
    pub raw_output: bool,
}

impl Default for Config {
    /// 512 KiB per client, on top of the kernel's socket buffers, absorbs bursts while
    /// a healthy client's writer waits to be scheduled or its network path stalls
    /// briefly, and bounds queued data for 64 clients at 32 MiB.
    fn default() -> Self {
        Self {
            max_clients: 64,
            queue_bytes: 512 * 1024,
            write_timeout: Duration::from_secs(10),
            print_messages: false,
            raw_output: false,
        }
    }
}

pub struct Server {
    listener: TcpListener,
    shared: Arc<Shared>,
    printer: Option<Printer>,
    /// Ids of connections whose reader has finished its work and can be joined.
    ended: Receiver<PeerId>,
}

/// Controls a running server from another thread.
pub struct ServerHandle {
    shared: Arc<Shared>,
    wake_addr: SocketAddr,
}

struct Shared {
    registry: Registry<Arc<TcpStream>>,
    config: Config,
    stopping: AtomicBool,
    /// Admitted connections that have not yet ended.
    clients: AtomicUsize,
    ended: Sender<PeerId>,
}

impl Server {
    pub fn bind<A: ToSocketAddrs>(addr: A, config: Config) -> io::Result<Self> {
        let invalid = |msg| Err(io::Error::new(io::ErrorKind::InvalidInput, msg));
        if config.max_clients == 0 {
            return invalid("max_clients must be at least 1");
        }
        if config.queue_bytes < READ_CHUNK + CHUNK_OVERHEAD {
            return invalid("queue_bytes must hold at least one full read chunk");
        }
        if config.write_timeout.is_zero() {
            return invalid("write_timeout must be positive");
        }
        let listener = TcpListener::bind(addr)?;
        let printer = if config.print_messages {
            Some(Printer::start()?)
        } else {
            None
        };
        let (ended_tx, ended) = channel();
        let shared = Arc::new(Shared {
            registry: Registry::new(config.queue_bytes),
            config,
            stopping: AtomicBool::new(false),
            clients: AtomicUsize::new(0),
            ended: ended_tx,
        });
        Ok(Self {
            listener,
            shared,
            printer,
            ended,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub fn handle(&self) -> io::Result<ServerHandle> {
        let mut wake_addr = self.local_addr()?;
        if wake_addr.ip().is_unspecified() {
            wake_addr.set_ip(match wake_addr.ip() {
                IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
                IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
            });
        }
        Ok(ServerHandle {
            shared: Arc::clone(&self.shared),
            wake_addr,
        })
    }

    /// Accepts connections until `ServerHandle::shutdown` is called, then disconnects
    /// every client and waits for all connection threads to finish.
    pub fn run(self) {
        let mut readers: HashMap<PeerId, JoinHandle<()>> = HashMap::new();
        let mut backoff = ACCEPT_BACKOFF_MIN;
        loop {
            let accepted = self.listener.accept();
            if self.shared.stopping.load(Ordering::Acquire) {
                break;
            }
            match accepted {
                Ok((stream, _)) => {
                    backoff = ACCEPT_BACKOFF_MIN;
                    // Joining is immediate: an ended reader has nothing left to do.
                    for id in self.ended.try_iter() {
                        if let Some(reader) = readers.remove(&id) {
                            let _ = reader.join();
                        }
                    }
                    // Over the limit, dropping the stream closes the connection.
                    if readers.len() < self.shared.config.max_clients {
                        let printer = self.printer.clone();
                        if let Some((id, reader)) = start_connection(&self.shared, stream, printer)
                        {
                            readers.insert(id, reader);
                        }
                    }
                }
                Err(e) => {
                    // Every accept error a working listener can return (EMFILE, ENFILE,
                    // ENOBUFS, ENOMEM, ECONNABORTED, ...) is transient. Backing off keeps
                    // descriptor exhaustion from turning into a busy loop.
                    log(format_args!("accept failed: {e}; retrying in {backoff:?}"));
                    thread::sleep(backoff);
                    backoff = (backoff * 2).min(ACCEPT_BACKOFF_MAX);
                }
            }
        }
        for stream in self.shared.registry.remove_all() {
            let _ = stream.shutdown(Shutdown::Both);
        }
        for (_, reader) in readers {
            let _ = reader.join();
        }
        // Dropping `self` drops the last sender to the printer, which then exits.
    }
}

impl ServerHandle {
    /// Stops the accept loop. `run` then disconnects all clients and returns.
    pub fn shutdown(&self) {
        self.shared.stopping.store(true, Ordering::Release);
        // Wake the blocked accept(). If this fails, the loop stops at the next accept.
        let _ = TcpStream::connect_timeout(&self.wake_addr, Duration::from_secs(1));
    }

    /// Admitted connections that have not yet ended.
    pub fn active_clients(&self) -> usize {
        self.shared.clients.load(Ordering::Acquire)
    }
}

/// Writes a diagnostic to stderr, ignoring failures: a closed stderr must not take the
/// server down (`eprintln!` would panic). A full stderr pipe blocks the caller.
fn log(msg: std::fmt::Arguments<'_>) {
    let _ = writeln!(io::stderr(), "{msg}");
}

/// Admits a connection and returns the id and reader thread of the connection.
fn start_connection(
    shared: &Arc<Shared>,
    stream: TcpStream,
    printer: Option<Printer>,
) -> Option<(PeerId, JoinHandle<()>)> {
    if let Err(e) = stream.set_write_timeout(Some(shared.config.write_timeout)) {
        log(format_args!("cannot set write timeout: {e}"));
        return None;
    }
    shared.clients.fetch_add(1, Ordering::AcqRel);
    let stream = Arc::new(stream);
    let (id, queue) = shared.registry.admit(Arc::clone(&stream));
    // From here on, dropping `conn` undoes the admission.
    let mut conn = Connection {
        shared: Arc::clone(shared),
        id,
        stream,
        writer: None,
    };
    let reader = spawn_worker("reader", move || {
        let stream = Arc::clone(&conn.stream);
        match spawn_worker("writer", move || write_loop(&stream, &queue)) {
            Ok(writer) => conn.writer = Some(writer),
            Err(e) => {
                log(format_args!("client {id}: cannot start writer: {e}"));
                return;
            }
        }
        read_loop(&conn, printer.as_ref());
    });
    match reader {
        Ok(reader) => Some((id, reader)),
        Err(e) => {
            log(format_args!("client {id}: cannot start reader: {e}"));
            None
        }
    }
}

/// On failure the closure is dropped, and with it whatever it owns.
fn spawn_worker(name: &str, f: impl FnOnce() + Send + 'static) -> io::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name(name.into())
        .stack_size(WORKER_STACK)
        .spawn(f)
}

/// An admitted client, owned by its reader thread. Dropping it disconnects the client,
/// waits for its writer and reports the end, also if the reader panics.
struct Connection {
    shared: Arc<Shared>,
    id: PeerId,
    stream: Arc<TcpStream>,
    writer: Option<JoinHandle<()>>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.shared.registry.remove(self.id);
        let _ = self.stream.shutdown(Shutdown::Both);
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
        // Report before counting down, so that once the count shows a connection gone
        // the accept loop will join its reader before admitting the next one.
        let _ = self.shared.ended.send(self.id);
        self.shared.clients.fetch_sub(1, Ordering::AcqRel);
    }
}

fn read_loop(conn: &Connection, printer: Option<&Printer>) {
    let mut buf = [0; READ_CHUNK];
    let mut renderer = Renderer::new(conn.shared.config.raw_output);
    loop {
        let n = match (&*conn.stream).read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        };
        let chunk: Chunk = Arc::from(&buf[..n]);
        for evicted in conn.shared.registry.relay(conn.id, &chunk) {
            // Ends the evicted client's read, and its write if it is blocked.
            let _ = evicted.shutdown(Shutdown::Both);
        }
        if let Some(printer) = printer {
            let mut line = Vec::with_capacity(n + 1);
            renderer.render(&chunk, &mut line);
            line.push(b'\n');
            printer.print(line);
        }
    }
    if let Some(printer) = printer {
        // Bytes of a character cut off by the end of the stream.
        let mut line = Vec::new();
        renderer.finish(&mut line);
        if !line.is_empty() {
            line.push(b'\n');
            printer.print(line);
        }
    }
}

/// Ends when the client is removed or a write fails or times out. Shutting the socket
/// down then ends the reader's read, if it is still running.
fn write_loop(mut stream: &TcpStream, queue: &Outbox) {
    while let Some(chunk) = queue.pop() {
        if stream.write_all(&chunk).is_err() {
            break;
        }
    }
    let _ = stream.shutdown(Shutdown::Both);
}

/// Prints received chunks on its own thread, so a slow or blocked stdout never holds up
/// relaying. Lines that do not fit in the bounded backlog are counted and reported. The
/// thread ends once every sender is gone, after `Server::run` returns; if stdout stays
/// blocked forever, it stays blocked with it.
#[derive(Clone)]
struct Printer {
    lines: SyncSender<Vec<u8>>,
    skipped: Arc<AtomicU64>,
}

impl Printer {
    fn start() -> io::Result<Self> {
        let (lines, backlog) = sync_channel(PRINT_BACKLOG);
        let skipped = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&skipped);
        thread::Builder::new()
            .name("printer".into())
            .spawn(move || print_loop(&backlog, &counter))?;
        Ok(Self { lines, skipped })
    }

    fn print(&self, line: Vec<u8>) {
        if self.lines.try_send(line).is_err() {
            self.skipped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn print_loop(backlog: &Receiver<Vec<u8>>, skipped: &AtomicU64) {
    for line in backlog {
        // Errors are ignored: a closed stdout must not affect the relay.
        let mut out = io::stdout().lock();
        let _ = out.write_all(&line);
        let n = skipped.swap(0, Ordering::Relaxed);
        if n > 0 {
            let _ = writeln!(out, "[{n} received chunks not printed: output too slow]");
        }
    }
}
