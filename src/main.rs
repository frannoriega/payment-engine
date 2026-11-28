mod account;
mod engine;
mod event;
mod processor;
mod source;
mod transaction;
mod types;

use std::path::PathBuf;

use clap::{Parser, ValueEnum};

use crate::{engine::ShardedEngine, source::CsvSource};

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

    /// Number of worker threads; clients are sharded across them
    /// (`client % workers`). Defaults to the number of available CPUs.
    #[arg(long)]
    workers: Option<usize>,
}

#[derive(Clone, Copy, ValueEnum)]
enum SourceKind {
    /// CSV file with a `type, client, tx, amount` header.
    Csv,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let workers = cli.workers.unwrap_or_else(|| {
        std::thread::available_parallelism().map_or(1, |n| n.get())
    });
    let mut engine = ShardedEngine::new(workers);

    // `TxSource` uses `async fn`, so it isn't object-safe: each source kind is
    // built here and handed to the generic `run` instead of a `Box<dyn _>`.
    match cli.source {
        SourceKind::Csv => engine.run(CsvSource::from_path(&cli.input).await?).await?,
    }

    // TODO: write the final account states to stdout as CSV.
    let _processors = engine.finish().await?;
    Ok(())
}
