//! Interactive client.
//!
//! The wire format is the original program's: for each input line the client sends
//! `name:line`, with no delimiter or framing, and the server forwards those bytes as
//! they arrive. TCP does not preserve write boundaries, so a receiver may see one
//! message split across reads or several messages joined.
//!
//! Two threads share the connection: one reads input lines and sends them, the other
//! prints what the server relays. The calling thread waits for whichever ends first.
//! Standard input cannot be interrupted portably without `unsafe`, so on a server
//! disconnect the input thread is left blocked and the session ends without it.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

use crate::display::Renderer;

const CONNECTED: &[u8] = b"connection was successful\n";
const NAME_PROMPT: &[u8] = b"please enter your name?\n";
const INPUT_PROMPT: &[u8] = b"type and we will send(type exit)...\n";
const RESPONSE: &[u8] = b"Response was ";
const RESPONSE_END: &[u8] = b"\n ";

/// A line consisting of exactly these bytes ends the session without sending anything.
const EXIT_COMMAND: &[u8] = b"exit";

/// Bytes read from the server per `read` call; each read is printed as one response.
const READ_CHUNK: usize = 4096;

/// After the user leaves, how long to wait for the server to close its side.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);

/// Why the session ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The user typed `exit` or input ended.
    Left,
    /// The server closed the connection.
    ServerClosed,
}

/// Runs one chat session over `stream`.
///
/// `input` is read on its own thread. When the server disconnects first, `run` returns
/// without waiting for that thread, which stays blocked in `input` until it yields a
/// line or end of file; a process that then exits does not have to wait for the user.
pub fn run<R, W>(stream: TcpStream, input: R, output: W, raw: bool) -> io::Result<Outcome>
where
    R: Read + Send + 'static,
    W: Write + Send + 'static,
{
    let stream = Arc::new(stream);
    let output = Arc::new(Mutex::new(output));
    print(&output, &[CONNECTED])?;
    let (events, first_event) = mpsc::channel();

    let receiver = {
        let (stream, output, events) = (Arc::clone(&stream), Arc::clone(&output), events.clone());
        thread::Builder::new()
            .name("receiver".into())
            .spawn(move || {
                let _ = events.send(Event::Server(receive(&stream, &output, raw)));
            })?
    };
    let sender = {
        let (stream, output) = (Arc::clone(&stream), Arc::clone(&output));
        thread::Builder::new().name("input".into()).spawn(move || {
            let _ = events.send(Event::Input(send_input(&stream, input, &output)));
        })
    };
    if let Err(e) = sender {
        // Ends the receiver.
        let _ = stream.shutdown(Shutdown::Both);
        return Err(e);
    }

    let event = first_event.recv();
    if let Ok(Event::Input(_)) = event {
        // Close only the sending side, so the server reads everything sent and then
        // EOF, and wait for it to close its side. Shutting down reading here would make
        // the kernel reset the connection if data still arrived, discarding unsent bytes.
        let _ = stream.shutdown(Shutdown::Write);
        let _ = first_event.recv_timeout(CLOSE_TIMEOUT);
    }
    let _ = stream.shutdown(Shutdown::Both);
    match event {
        Ok(Event::Input(result)) => {
            let _ = receiver.join();
            result.map(|()| Outcome::Left)
        }
        Ok(Event::Server(result)) => result.map(|()| Outcome::ServerClosed),
        Err(mpsc::RecvError) => Err(io::Error::other("client thread panicked")),
    }
}

/// How a client thread ended.
enum Event {
    Input(io::Result<()>),
    Server(io::Result<()>),
}

fn send_input<W: Write>(
    mut stream: &TcpStream,
    input: impl Read,
    output: &Mutex<W>,
) -> io::Result<()> {
    let mut input = BufReader::new(input);
    print(output, &[NAME_PROMPT])?;
    let Some(name) = read_line(&mut input)? else {
        return Ok(());
    };
    print(output, &[INPUT_PROMPT])?;
    while let Some(line) = read_line(&mut input)? {
        if line == EXIT_COMMAND {
            break;
        }
        stream.write_all(&compose(&name, &line))?;
    }
    Ok(())
}

/// The bytes sent for one input line.
fn compose(name: &[u8], line: &[u8]) -> Vec<u8> {
    [name, b":", line].concat()
}

/// Reads the next input line without its `\n` or `\r\n`. A final line without a
/// newline counts as a line. Returns `None` at end of input.
fn read_line(input: &mut impl BufRead) -> io::Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    if input.read_until(b'\n', &mut line)? == 0 {
        return Ok(None);
    }
    if line.ends_with(b"\n") {
        line.pop();
        if line.ends_with(b"\r") {
            line.pop();
        }
    }
    Ok(Some(line))
}

/// Prints every chunk from the server until it closes the connection.
fn receive<W: Write>(mut stream: &TcpStream, output: &Mutex<W>, raw: bool) -> io::Result<()> {
    let mut buf = [0; READ_CHUNK];
    let mut renderer = Renderer::new(raw);
    let mut text = Vec::new();
    loop {
        let n = match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        text.clear();
        renderer.render(&buf[..n], &mut text);
        print(output, &[RESPONSE, &text, RESPONSE_END])?;
    }
    text.clear();
    renderer.finish(&mut text);
    if !text.is_empty() {
        print(output, &[RESPONSE, &text, RESPONSE_END])?;
    }
    Ok(())
}

/// Writes `parts` as one unit, so the two threads' output never interleaves.
fn print<W: Write>(output: &Mutex<W>, parts: &[&[u8]]) -> io::Result<()> {
    let mut out = output.lock().unwrap_or_else(PoisonError::into_inner);
    for part in parts {
        out.write_all(part)?;
    }
    out.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn compose_is_byte_transparent() {
        assert_eq!(compose(b"alice", b"hello"), b"alice:hello");
        assert_eq!(compose(b"alice", b""), b"alice:");
        assert_eq!(compose(b"", b""), b":");
        assert_eq!(compose(b"a:b", b"c:d"), b"a:b:c:d");
        assert_eq!(
            compose(b"n\x00\xff", b"\xc3\x28\x1b[2J"),
            b"n\x00\xff:\xc3\x28\x1b[2J"
        );
    }

    fn lines(input: impl Read) -> Vec<Vec<u8>> {
        // A one-byte buffer reassembles lines from the smallest possible reads.
        let mut input = BufReader::with_capacity(1, input);
        let mut lines = Vec::new();
        while let Some(line) = read_line(&mut input).unwrap() {
            lines.push(line);
        }
        assert_eq!(
            read_line(&mut input).unwrap(),
            None,
            "stays at end of input"
        );
        lines
    }

    #[test]
    fn read_line_removes_one_line_ending() {
        let input = &b"alice\r\nhello\n\nlone\r\ntwo\n\nkeep\r\rlast"[..];
        let expected: Vec<&[u8]> = vec![
            b"alice",
            b"hello",
            b"",
            b"lone",
            b"two",
            b"",
            b"keep\r\rlast",
        ];
        assert_eq!(lines(input), expected);
        assert!(lines(&b""[..]).is_empty());
        assert_eq!(lines(&b"\n"[..]), vec![b"".to_vec()]);
        assert_eq!(lines(&b"x\n\n"[..]), vec![b"x".to_vec(), b"".to_vec()]);
        assert_eq!(lines(&b"hi\r"[..]), vec![b"hi\r".to_vec()]);
    }

    #[test]
    fn read_line_keeps_every_byte() {
        let input = &b"na\xffme\nline with \x00 nul\nexit"[..];
        let expected: Vec<&[u8]> = vec![b"na\xffme", b"line with \x00 nul", EXIT_COMMAND];
        assert_eq!(lines(input), expected);
    }

    #[test]
    fn final_line_is_delivered_despite_incoming_traffic_at_exit() {
        // Closing both directions while data still arrives makes Linux reset the
        // connection and discard what is not yet sent. The reader starts late so the
        // tail of the 4 MiB line is still in the client's send buffer at EOF.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let flood = {
            let (mut s, stop) = (server.try_clone().unwrap(), Arc::clone(&stop));
            thread::spawn(move || {
                while !stop.load(Ordering::Acquire) && s.write_all(&[b'f'; 1024]).is_ok() {
                    thread::sleep(Duration::from_millis(1));
                }
            })
        };
        let line = vec![b'L'; 4 << 20];
        let mut input = b"bob\n".to_vec();
        input.extend_from_slice(&line);
        let (tx, done) = mpsc::channel();
        thread::spawn(move || tx.send(run(client, Cursor::new(input), io::sink(), false)));
        thread::sleep(Duration::from_millis(300));
        let mut received = Vec::new();
        let mut reader = server.try_clone().unwrap();
        let mut buf = vec![0; 64 << 10];
        // Read slowly, so megabytes are still queued in the client when it shuts down.
        while let Ok(n) = reader.read(&mut buf) {
            if n == 0 {
                break;
            }
            received.extend_from_slice(&buf[..n]);
            thread::sleep(Duration::from_millis(1));
        }
        stop.store(true, Ordering::Release);
        flood.join().unwrap();
        server.shutdown(Shutdown::Both).unwrap();
        let outcome = done.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(outcome.unwrap(), Outcome::Left);
        assert_eq!(received.len(), 4 + line.len(), "final line truncated");
        assert!(received.starts_with(b"bob:") && received[4..] == line[..]);
    }
}
