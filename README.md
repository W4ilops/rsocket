# rsocket

A small TCP chat relay and its interactive client. It speaks the same protocol as
the C program it replaces, so either client works with either server.

## Build

    cargo build --release

The binaries are written to `target/release/`. Tested with Rust 1.100.

## Server

    rsocket-server [--addr IP:PORT] [--max-clients N] [--raw]

Listens on `127.0.0.1:2000` by default and serves at most 64 clients at once;
further connections are closed immediately. Each received chunk is printed on its
own line, with control characters and invalid UTF-8 escaped unless `--raw` is given.

A client that falls more than 512 KiB behind, or whose socket accepts no data for
10 seconds, is disconnected. Other clients are not slowed down by it.

## Client

    rsocket-client [--addr IP:PORT] [--raw]

Connects to `127.0.0.1:2000` by default and asks for a name. Each line typed is then
sent as `name:line`; `exit` ends the session. Received data is printed as
`Response was ...`, escaped unless `--raw` is given. The exit status is 0 when the
user leaves, 1 if the connection fails or the server closes it, and 2 for invalid
arguments.

## Protocol

There is no framing: the server forwards the bytes it reads from one client,
unchanged, to every other client. TCP does not preserve message boundaries, so
consecutive messages may arrive joined or split.

## Security

There is no authentication or encryption. Anyone who can reach the port can read
all messages and send under any name. Keep the server on loopback or a trusted
network. Idle clients keep their slot indefinitely, so 64 open connections lock
everyone else out.

## Tests

    cargo test

`tests/interop.rs` runs the C programs against the Rust ones. It needs them built
separately, with the server confined to loopback, and uses port 2000:

    RSOCKET_C_SERVER=/path/to/server RSOCKET_C_CLIENT=/path/to/client \
        cargo test --test interop -- --ignored
