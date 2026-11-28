mod account;
mod engine;
mod event;
mod export;
mod processor;
mod source;
mod threads;
mod transaction;
mod types;

use std::path::PathBuf;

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
}

#[derive(Clone, Copy, ValueEnum)]
enum SourceKind {
    /// CSV file with a `type, client, tx, amount` header.
    Csv,
}

#[derive(Clone, Copy, ValueEnum)]
enum ExportKind {
    /// CSV with a `client, available, held, total, locked` header, on stdout.
    Stdout,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let (workers, parsers) = threads::split(threads::available(), cli.workers, cli.parsers);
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
    let accounts = processors.iter().flat_map(|p| p.accounts()).collect();

    // Like `TxSource`, `AccountExport` isn't object-safe, so each export kind
    // is matched here rather than boxed.
    match cli.export {
        ExportKind::Stdout => CsvExport::stdout().export(accounts).await?,
    }
    Ok(())
}
