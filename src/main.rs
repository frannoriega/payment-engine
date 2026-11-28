mod account;
mod event;
mod processor;
mod source;
mod transaction;
mod types;

// `u16` per requirements
pub type ClientId = u16;
// `u32` per requirements;
pub type TxId = u32;

use std::path::PathBuf;

use clap::{Parser, ValueEnum};

use crate::{
    event::Event,
    processor::EventProcessor,
    source::{CsvSource, TxSource},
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
}

#[derive(Clone, Copy, ValueEnum)]
enum SourceKind {
    /// CSV file with a `type, client, tx, amount` header.
    Csv,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let processor = EventProcessor::new();

    // `TxSource` uses `async fn`, so it isn't object-safe: each source kind is
    // built here and handed to the generic `run` instead of a `Box<dyn _>`.
    match cli.source {
        SourceKind::Csv => run(CsvSource::from_path(&cli.input).await?, &processor).await,
    }

    // TODO: write the final account states to stdout as CSV.
    Ok(())
}

async fn run(mut source: impl TxSource, processor: &EventProcessor) {
    while let Some(tx) = source.next().await {
        // A bad record or a rejected transaction shouldn't stop the run: report
        // it on stderr (stdout is reserved for the accounts output) and move on.
        let result = tx.and_then(|tx| processor.process(Event::from(tx)));
        if let Err(e) = result {
            eprintln!("skipping transaction: {e:#}");
        }
    }
}
