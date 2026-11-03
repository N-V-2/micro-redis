//! Command-line flags. Hand-rolled to keep dependencies to tokio only.

use std::net::IpAddr;

/// Port used when `--port` is not given (the same as Redis).
pub const DEFAULT_PORT: u16 = 6379;

/// The `--help` text.
pub const USAGE: &str = "\
Usage: micro-redis [--port PORT] [--bind ADDR]

Options:
  -p, --port PORT   TCP port to listen on (default 6379)
  -b, --bind ADDR   IP address to listen on (default 127.0.0.1; use 0.0.0.0 for all interfaces)
  -h, --help        Show this help";

#[derive(Debug, Clone, PartialEq, Eq)]
/// Where the server listens.
pub struct Config {
    /// TCP port (`--port`).
    pub port: u16,
    /// IP address (`--bind`).
    pub bind: IpAddr,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            port: DEFAULT_PORT,
            bind: IpAddr::from([127, 0, 0, 1]),
        }
    }
}

/// What `main` should do.
#[derive(Debug, PartialEq, Eq)]
pub enum Action {
    /// Start the server with this configuration.
    Run(Config),
    /// Print [`USAGE`] and exit.
    Help,
}

/// Parse arguments (without the program name). Accepts `--port 7000`,
/// `--port=7000` and `-p 7000`, and the same forms for `--bind`.
pub fn parse_args<I, S>(args: I) -> Result<Action, String>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut config = Config::default();
    let mut args = args.into_iter().map(Into::into);
    while let Some(arg) = args.next() {
        let (flag, inline_value) = match arg.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => {
                (flag.to_string(), Some(value.to_string()))
            }
            _ => (arg.clone(), None),
        };
        let mut value = |name: &str| {
            inline_value
                .clone()
                .or_else(|| args.next())
                .ok_or_else(|| format!("{name} needs a value"))
        };
        match flag.as_str() {
            "-h" | "--help" => return Ok(Action::Help),
            "-p" | "--port" => {
                let raw = value("--port")?;
                config.port = raw.parse().map_err(|_| format!("invalid port '{raw}'"))?;
            }
            "-b" | "--bind" => {
                let raw = value("--bind")?;
                config.bind = raw
                    .parse()
                    .map_err(|_| format!("invalid bind address '{raw}'"))?;
            }
            other => return Err(format!("unknown argument '{other}'")),
        }
    }
    Ok(Action::Run(config))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(args: &[&str]) -> Result<Action, String> {
        parse_args(args.iter().copied())
    }

    fn port(args: &[&str]) -> u16 {
        match run(args) {
            Ok(Action::Run(c)) => c.port,
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn defaults() {
        assert_eq!(run(&[]), Ok(Action::Run(Config::default())));
        assert_eq!(port(&[]), 6379);
    }

    #[test]
    fn port_forms() {
        assert_eq!(port(&["--port", "7000"]), 7000);
        assert_eq!(port(&["--port=7001"]), 7001);
        assert_eq!(port(&["-p", "7002"]), 7002);
        assert_eq!(port(&["-p", "0"]), 0);
    }

    #[test]
    fn bind_forms() {
        let Ok(Action::Run(c)) = run(&["--bind", "0.0.0.0", "-p", "1234"]) else {
            panic!()
        };
        assert_eq!(c.bind, IpAddr::from([0, 0, 0, 0]));
        assert_eq!(c.port, 1234);
        let Ok(Action::Run(c)) = run(&["--bind=::1"]) else {
            panic!()
        };
        assert_eq!(c.bind.to_string(), "::1");
    }

    #[test]
    fn errors_and_help() {
        assert_eq!(run(&["--help"]), Ok(Action::Help));
        assert!(run(&["--port"]).is_err());
        assert!(run(&["--port", "70000"]).is_err());
        assert!(run(&["--port", "abc"]).is_err());
        assert!(run(&["--bind", "localhost"]).is_err());
        assert!(run(&["--verbose"]).is_err());
    }
}
