use rudis_server::{Config, Server};
use tracing::error;
use tracing_subscriber::EnvFilter;

fn parse_args() -> Result<Config, String> {
    let mut config = Config::default();
    let mut host = "127.0.0.1".to_string();
    let mut port = 6379u16;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--port" | "-p" => {
                let raw = args.next().ok_or("--port requires a value")?;
                port = raw.parse().map_err(|_| format!("invalid port: {raw}"))?;
            }
            "--host" => {
                host = args.next().ok_or("--host requires a value")?;
            }
            "--aof" => {
                let raw = args.next().ok_or("--aof requires a file path")?;
                config.aof_path = Some(raw.into());
            }
            "--snapshot" => {
                let raw = args.next().ok_or("--snapshot requires a file path")?;
                config.snapshot_path = Some(raw.into());
            }
            "--help" | "-h" => {
                println!(
                    "rudis-server — a Redis-compatible in-memory key-value store\n\n\
                     USAGE: rudis-server [OPTIONS]\n\n\
                     OPTIONS:\n\
                     \x20   --host <addr>       bind address        [default: 127.0.0.1]\n\
                     \x20   --port <port>       bind port           [default: 6379]\n\
                     \x20   --aof <path>        enable append-only-file persistence\n\
                     \x20   --snapshot <path>   enable BGSAVE snapshots"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    config.addr = format!("{host}:{port}");
    Ok(config)
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = match parse_args() {
        Ok(config) => config,
        Err(msg) => {
            eprintln!("error: {msg}");
            std::process::exit(2);
        }
    };

    let server = match Server::bind(config).await {
        Ok(server) => server,
        Err(err) => {
            error!(%err, "failed to bind");
            std::process::exit(1);
        }
    };

    if let Err(err) = server.run().await {
        error!(%err, "server terminated");
        std::process::exit(1);
    }
}
