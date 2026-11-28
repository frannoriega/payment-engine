//! Sources of transactions.
//!
//! A [`TxSource`] yields transactions one at a time, so the engine never needs
//! the whole input in memory. CSV files are the first implementation; other
//! sources (TCP streams, message queues, ...) only need to implement the trait.

pub mod csv;

use crate::transaction::Tx;

pub use self::csv::{CsvOptions, CsvSource};

pub trait TxSource {
    /// Returns the next transaction, or `None` once the source is exhausted.
    ///
    /// A malformed record yields `Some(Err(_))`; the source stays usable, so the
    /// caller decides whether to skip the bad record or abort.
    async fn next(&mut self) -> Option<anyhow::Result<Tx>>;
}
