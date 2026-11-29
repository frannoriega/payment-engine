//! Sources of transactions.
//!
//! A [`TxSource`] yields transactions one at a time, so the engine never needs
//! the whole input in memory. CSV files are the first implementation; other
//! sources (TCP streams, message queues, ...) only need to implement the trait.

pub mod csv;

use crate::transaction::Tx;

pub use self::csv::{CsvOptions, CsvSource};

/// Why a source couldn't produce a transaction.
#[derive(Debug, thiserror::Error)]
pub enum SourceError {
    /// One record couldn't be parsed. Only that record is lost: the source
    /// stays usable and the next call moves on to the following record.
    #[error("{0:#}")]
    Malformed(anyhow::Error),
    /// The input itself failed (a read error, a lost block, ...), so some
    /// transactions are missing. Results built from the rest would be wrong,
    /// so the run must stop. The source ends after yielding this.
    #[error("{0:#}")]
    Fatal(anyhow::Error),
}

/// A stream of transactions, in the order they must be applied.
pub trait TxSource {
    /// Returns the next transaction, or `None` once the source is exhausted.
    ///
    /// See [`SourceError`] for the two kinds of failure: a malformed record
    /// can be skipped, a fatal error can't.
    async fn next(&mut self) -> Option<Result<Tx, SourceError>>;
}
