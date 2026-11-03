//! The `micro-redis` binary: parse the command-line flags, start tokio's
//! multi-threaded runtime, bind the port and serve clients until killed.

use std::net::SocketAddr;
use std::process::ExitCode;

use micro_redis::cli::{Action, USAGE, parse_args};

fn main() -> ExitCode {
    let config = match parse_args(std::env::args().skip(1)) {
        Ok(Action::Run(config)) => config,
        Ok(Action::Help) => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(msg) => {
            eprintln!("error: {msg}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };

    // One worker thread per CPU core by default.
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: could not start the tokio runtime: {e}");
            return ExitCode::FAILURE;
        }
    };

    runtime.block_on(async move {
        let addr = SocketAddr::new(config.bind, config.port);
        let listener = match tokio::net::TcpListener::bind(addr).await {
            Ok(listener) => listener,
            Err(e) => {
                eprintln!("error: could not listen on {addr}: {e}");
                return ExitCode::FAILURE;
            }
        };
        match listener.local_addr() {
            Ok(actual) => println!("micro-redis listening on {actual}"),
            Err(_) => println!("micro-redis listening on {addr}"),
        }
        micro_redis::serve(listener).await;
        ExitCode::SUCCESS
    })
}
