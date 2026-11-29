//! Destinations for the final account states.
//!
//! An [`AccountExport`] receives every account once processing is done. CSV
//! on stdout is the only implementation today; other destinations (files,
//! databases, message queues, ...) only need to implement the trait.

pub mod csv;

use crate::account::Account;

pub use self::csv::CsvExport;

/// A destination for the final account states.
pub trait AccountExport {
    /// Exports the final state of every account, each client exactly once and
    /// in no particular order (implementations sort if they need to).
    ///
    /// `async` like [`TxSource`](crate::source::TxSource), so network-backed
    /// exports fit without changing the trait.
    async fn export(&mut self, accounts: Vec<Account>) -> anyhow::Result<()>;
}
