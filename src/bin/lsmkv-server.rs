//! `lsmkv-server`: serve an lsmkv database over the Redis protocol.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use lsmkv::server::{self, Handler, client};
use lsmkv::{Db, Options};

const USAGE: &str = "\
lsmkv-server - an LSM-tree key-value store speaking the Redis protocol

USAGE:
    lsmkv-server [OPTIONS]

OPTIONS:
    --bind <ADDR>         Address to listen on            [default: 127.0.0.1]
    --port <PORT>         Port to listen on (0 = random)  [default: 6379]
    --dir <PATH>          Data directory                  [default: ./lsmkv-data]
    --memtable-mb <MB>    Memtable size before flushing   [default: 4]
    --sync                fsync the WAL on every write (durable across power loss)
    --demo                Start on a random port with a throwaway data directory,
                          run a scripted client session against it and exit
    -h, --help            Print this help
    -V, --version         Print version
";

struct Config {
    bind: String,
    port: u16,
    dir: PathBuf,
    memtable_mb: usize,
    sync: bool,
    demo: bool,
}

fn parse_args() -> Result<Option<Config>, String> {
    let mut cfg = Config {
        bind: "127.0.0.1".into(),
        port: 6379,
        dir: PathBuf::from("lsmkv-data"),
        memtable_mb: 4,
        sync: false,
        demo: false,
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut value = |name: &str| {
            args.next()
                .ok_or_else(|| format!("missing value for {name}"))
        };
        match arg.as_str() {
            "--bind" => cfg.bind = value("--bind")?,
            "--port" => {
                cfg.port = value("--port")?
                    .parse()
                    .map_err(|_| "invalid --port".to_string())?
            }
            "--dir" => cfg.dir = PathBuf::from(value("--dir")?),
            "--memtable-mb" => {
                cfg.memtable_mb = value("--memtable-mb")?
                    .parse()
                    .ok()
                    .filter(|&m| m > 0)
                    .ok_or_else(|| "invalid --memtable-mb".to_string())?
            }
            "--sync" => cfg.sync = true,
            "--demo" => cfg.demo = true,
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(None);
            }
            "-V" | "--version" => {
                println!("lsmkv-server {}", env!("CARGO_PKG_VERSION"));
                return Ok(None);
            }
            other => return Err(format!("unknown argument '{other}' (see --help)")),
        }
    }
    Ok(Some(cfg))
}

fn main() -> ExitCode {
    let cfg = match parse_args() {
        Ok(Some(cfg)) => cfg,
        Ok(None) => return ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("lsmkv-worker")
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("error: failed to start runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let result = if cfg.demo {
        run_demo(&runtime)
    } else {
        runtime.block_on(run(cfg))
    };
    // Dropping the runtime closes remaining connections, which releases the
    // last references to the database and stops its background thread.
    drop(runtime);
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cfg: Config) -> Result<(), Box<dyn std::error::Error>> {
    let opts = Options {
        memtable_size: cfg.memtable_mb << 20,
        sync_writes: cfg.sync,
        ..Options::default()
    };
    let db = Arc::new(Db::open(&cfg.dir, opts)?);
    let recovered = db.stats();
    let addr: SocketAddr = format!("{}:{}", cfg.bind, cfg.port).parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let local = listener.local_addr()?;
    println!(
        "lsmkv-server {} listening on {local} (data: {}, {} tables, {} bytes)",
        env!("CARGO_PKG_VERSION"),
        cfg.dir.display(),
        recovered.total_files(),
        recovered.total_bytes(),
    );
    if recovered.recovered_bytes_dropped > 0 {
        println!(
            "recovery: discarded {} bytes of torn WAL tail",
            recovered.recovered_bytes_dropped
        );
    }
    println!(
        "connect with: redis-cli -p {}   or   lsmkv-cli -p {}",
        local.port(),
        local.port()
    );

    let handler = Arc::new(Handler::new(db, local.port()));
    server::serve(listener, handler, async {
        let _ = tokio::signal::ctrl_c().await;
        println!("\nshutting down");
    })
    .await?;
    Ok(())
}

fn run_demo(runtime: &tokio::runtime::Runtime) -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join(format!("lsmkv-demo-{}", std::process::id()));
    let db = Arc::new(Db::open(&dir, Options::default())?);
    let listener = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
    let addr = listener.local_addr()?;
    let handler = Arc::new(Handler::new(db, addr.port()));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server = runtime.spawn(server::serve(listener, handler.clone(), async {
        let _ = stop_rx.await;
    }));

    println!(
        "demo server listening on {addr} (data in {})\n",
        dir.display()
    );
    let mut c = client::Client::connect(addr)?;
    let result = client::run_demo(&mut c, &addr.to_string(), &mut std::io::stdout());
    drop(c);
    let _ = stop_tx.send(());
    let _ = runtime.block_on(server);
    result?;
    // The connection task may still hold the handler for a moment after the
    // client hangs up; wait for it so the database is closed (and its
    // directory lock released) before removing the directory.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while Arc::strong_count(&handler) > 1 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    drop(handler);
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
