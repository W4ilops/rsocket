#![forbid(unsafe_code)]

use std::io::{self, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::ExitCode;

use rsocket::DEFAULT_ADDR;
use rsocket::client::{self, Outcome};

const USAGE: &str = "usage: rsocket-client [--addr IP:PORT] [--raw]";

/// `Err(None)` asks for the usage text; `Err(Some(msg))` is a usage error.
fn parse_args(
    mut args: impl Iterator<Item = String>,
) -> Result<(SocketAddr, bool), Option<String>> {
    let (mut addr, mut raw) = (DEFAULT_ADDR, false);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--addr" => {
                let value = args.next().ok_or("--addr needs a value".to_string())?;
                addr = value
                    .parse()
                    .map_err(|_| format!("invalid address {value:?}"))?;
            }
            "--raw" => raw = true,
            "-h" | "--help" => return Err(None),
            _ => return Err(Some(format!("unknown argument {arg:?}"))),
        }
    }
    Ok((addr, raw))
}

fn main() -> ExitCode {
    let (addr, raw) = match parse_args(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(None) => {
            let _ = writeln!(io::stdout(), "{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(Some(msg)) => {
            report(format_args!("{msg}\n{USAGE}"));
            return ExitCode::from(2);
        }
    };
    let stream = match TcpStream::connect(addr) {
        Ok(stream) => stream,
        Err(e) => {
            report(format_args!("cannot connect to {addr}: {e}"));
            return ExitCode::FAILURE;
        }
    };
    match client::run(stream, io::stdin(), io::stdout(), raw) {
        Ok(Outcome::Left) => ExitCode::SUCCESS,
        Ok(Outcome::ServerClosed) => {
            report(format_args!("server closed the connection"));
            ExitCode::FAILURE
        }
        Err(e) => {
            report(format_args!("{e}"));
            ExitCode::FAILURE
        }
    }
}

/// Errors go to stderr; if stderr is closed there is nowhere left to report them.
fn report(msg: std::fmt::Arguments<'_>) {
    let _ = writeln!(io::stderr(), "rsocket-client: {msg}");
}
