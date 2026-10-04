#![forbid(unsafe_code)]

use std::io::{self, Write};
use std::net::SocketAddr;
use std::process::ExitCode;

use rsocket::DEFAULT_ADDR;
use rsocket::server::{Config, Server};

const USAGE: &str = "usage: rsocket-server [--addr IP:PORT] [--max-clients N] [--raw]";

/// `Err(None)` asks for the usage text; `Err(Some(msg))` is a usage error.
fn parse_args(
    mut args: impl Iterator<Item = String>,
) -> Result<(SocketAddr, Config), Option<String>> {
    let mut addr = DEFAULT_ADDR;
    let mut config = Config {
        print_messages: true,
        ..Config::default()
    };
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--addr" => {
                let value = args.next().ok_or("--addr needs a value".to_string())?;
                addr = value
                    .parse()
                    .map_err(|_| format!("invalid address {value:?}"))?;
            }
            "--max-clients" => {
                let value = args
                    .next()
                    .ok_or("--max-clients needs a value".to_string())?;
                config.max_clients = value
                    .parse()
                    .ok()
                    .filter(|&n| n > 0)
                    .ok_or_else(|| format!("invalid client limit {value:?}"))?;
            }
            "--raw" => config.raw_output = true,
            "-h" | "--help" => return Err(None),
            _ => return Err(Some(format!("unknown argument {arg:?}"))),
        }
    }
    Ok((addr, config))
}

fn main() -> ExitCode {
    let (addr, config) = match parse_args(std::env::args().skip(1)) {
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
    let server = match Server::bind(addr, config) {
        Ok(server) => server,
        Err(e) => {
            report(format_args!("cannot bind {addr}: {e}"));
            return ExitCode::FAILURE;
        }
    };
    let bound = server.local_addr().unwrap_or(addr);
    // Stdout is line buffered, so the banner is visible at once.
    let _ = writeln!(io::stdout(), "socket was bound successfully on {bound}");
    server.run();
    ExitCode::SUCCESS
}

/// Errors go to stderr; if stderr is closed there is nowhere left to report them.
fn report(msg: std::fmt::Arguments<'_>) {
    let _ = writeln!(io::stderr(), "rsocket-server: {msg}");
}
