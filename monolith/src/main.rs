//! PLACEHOLDER(#12): hand-written flags and Ctrl-C shutdown until the binary skeleton lands.
//!
//! `prometheus-monolith`: serves `/api/v1/query` over fake in-memory data.

use std::process::ExitCode;
use std::sync::Arc;

use prometheus_monolith::api::{self, AppState};
use prometheus_monolith::fake::FakeSource;

const DEFAULT_LISTEN_ADDRESS: &str = "0.0.0.0:9090";

const USAGE: &str = "\
usage: prometheus-monolith [--web.listen-address=<host:port>]

Serves the Prometheus instant query API (/api/v1/query) over fake,
generated in-memory series.

flags:
  --web.listen-address=<host:port>  address to listen on (default 0.0.0.0:9090)
  -h, --help                        show this help
";

fn main() -> ExitCode {
    let listen_address = match parse_args(std::env::args().skip(1)) {
        Ok(Some(address)) => address,
        Ok(None) => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(e) => {
            eprint!("error: {e}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };

    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("error: starting the Tokio runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(serve(&listen_address)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// The listen address, or `None` when help was asked for.
fn parse_args(args: impl Iterator<Item = String>) -> Result<Option<String>, String> {
    let mut listen_address = DEFAULT_LISTEN_ADDRESS.to_owned();
    let mut args = args;
    while let Some(arg) = args.next() {
        match arg.split_once('=') {
            Some(("--web.listen-address", value)) => listen_address = value.to_owned(),
            None if arg == "--web.listen-address" => {
                listen_address = args.next().ok_or("--web.listen-address needs a value")?;
            }
            None if arg == "-h" || arg == "--help" => return Ok(None),
            _ => return Err(format!("unknown argument {arg:?}")),
        }
    }
    Ok(Some(listen_address))
}

async fn serve(listen_address: &str) -> std::io::Result<()> {
    let state = Arc::new(AppState::new(Arc::new(FakeSource::default())));
    let listener = tokio::net::TcpListener::bind(listen_address).await?;
    eprintln!(
        "serving /api/v1/query over fake data on http://{}",
        listener.local_addr()?
    );
    axum::serve(listener, api::router(state))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Option<String>, String> {
        parse_args(args.iter().map(|s| (*s).to_owned()))
    }

    #[test]
    fn flags() {
        assert_eq!(parse(&[]), Ok(Some(DEFAULT_LISTEN_ADDRESS.to_owned())));
        assert_eq!(
            parse(&["--web.listen-address=127.0.0.1:9095"]),
            Ok(Some("127.0.0.1:9095".to_owned()))
        );
        assert_eq!(
            parse(&["--web.listen-address", "127.0.0.1:9095"]),
            Ok(Some("127.0.0.1:9095".to_owned()))
        );
        assert_eq!(parse(&["--help"]), Ok(None));
        assert!(parse(&["--web.listen-address"]).is_err());
        assert!(parse(&["--storage.tsdb.path=x"]).is_err());
    }
}
