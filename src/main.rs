//! A toy payments engine: reads transactions, applies them to client
//! accounts, and writes every account's final state.
//!
//! The pipeline is source → engine → export:
//!
//! - [`source`]: a [`TxSource`](source::TxSource) yields transactions in
//!   input order ([`CsvSource`] parses CSV on several threads).
//! - [`engine`]: [`ShardedEngine`] routes them by client to worker threads,
//!   each running an [`EventProcessor`](processor::EventProcessor) that
//!   applies the rules.
//! - [`export`]: an [`AccountExport`] writes the merged accounts
//!   ([`CsvExport`] to stdout).
//!
//! `main` only parses the CLI and wires these together. See `README.md` for
//! the assumptions and design notes.

mod account;
mod engine;
mod event;
mod export;
mod processor;
mod source;
mod telemetry;
mod threads;
mod transaction;
mod types;

use std::{net::SocketAddr, path::PathBuf, time::Instant};

use clap::{Parser, ValueEnum};

use crate::{
    engine::{EngineConfig, ShardedEngine},
    export::{AccountExport, CsvExport},
    source::{CsvOptions, CsvSource},
};

/// Processes a stream of transactions and reports the final state of every
/// client account.
#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// Where to read transactions from (a file path for file-based sources).
    input: PathBuf,

    /// Kind of transaction source `input` refers to.
    #[arg(long, value_enum, default_value_t = SourceKind::Csv)]
    source: SourceKind,

    /// Where to export the final account states.
    #[arg(long, value_enum, default_value_t = ExportKind::Stdout)]
    export: ExportKind,

    /// Number of worker threads; clients are sharded across them
    /// (`client % workers`). Defaults to 25% of the available CPUs, or to
    /// the CPUs `--parsers` leaves.
    #[arg(long)]
    workers: Option<usize>,

    /// Number of threads parsing the input. Defaults to 75% of the
    /// available CPUs, or to the CPUs `--workers` leaves.
    #[arg(long)]
    parsers: Option<usize>,

    /// Serve Prometheus metrics at `http://ADDR/metrics` while running,
    /// e.g. `127.0.0.1:9000`.
    #[arg(long, value_name = "ADDR")]
    metrics_addr: Option<SocketAddr>,

    /// Print all metrics to stderr, in the Prometheus text format, when the
    /// run ends.
    #[arg(long)]
    metrics_dump: bool,
}

/// Implementations of [`TxSource`](source::TxSource) selectable from the CLI.
#[derive(Clone, Copy, ValueEnum)]
enum SourceKind {
    /// CSV file with a `type, client, tx, amount` header.
    Csv,
}

/// Implementations of [`AccountExport`] selectable from the CLI.
#[derive(Clone, Copy, ValueEnum)]
enum ExportKind {
    /// CSV with a `client, available, held, total, locked` header, on stdout.
    Stdout,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    telemetry::init_logging();
    // Installed before anything registers a metric: handles taken earlier
    // would stay no-ops.
    let metrics = (cli.metrics_addr.is_some() || cli.metrics_dump)
        .then(|| telemetry::Metrics::install(cli.metrics_addr))
        .transpose()?;
    let started = Instant::now();

    let (workers, parsers) = threads::split(threads::available(), cli.workers, cli.parsers);
    telemetry::record_threads(workers, parsers);
    tracing::info!(workers, parsers, input = %cli.input.display(), "starting");
    let mut engine = ShardedEngine::new(EngineConfig {
        workers,
        ..EngineConfig::default()
    });

    // `TxSource` uses `async fn`, so it isn't object-safe: each source kind is
    // built here and handed to the generic `run` instead of a `Box<dyn _>`.
    match cli.source {
        SourceKind::Csv => {
            let options = CsvOptions {
                parsers,
                ..CsvOptions::default()
            };
            engine
                .run(CsvSource::from_path(&cli.input, options).await?)
                .await?
        }
    }

    // Each client lives in exactly one shard, so the shards' accounts
    // together are every account, once.
    let processors = engine.finish().await?;
    let accounts: Vec<_> = processors.iter().flat_map(|p| p.accounts()).collect();

    // Like `TxSource`, `AccountExport` isn't object-safe, so each export kind
    // is matched here rather than boxed.
    let count = accounts.len();
    match cli.export {
        ExportKind::Stdout => CsvExport::stdout().export(accounts).await?,
    }
    tracing::info!(
        accounts = count,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "done"
    );

    if cli.metrics_dump
        && let Some(metrics) = &metrics
    {
        eprint!("{}", metrics.render());
    }
    Ok(())
}
