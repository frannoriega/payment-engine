//! Transactions as a [`TxSource`](crate::source::TxSource) produces them.
//!
//! This mirrors the input format, one variant per `type` value. The engine
//! converts it into an [`Event`](crate::event::Event) before processing.

use rust_decimal::Decimal;

use crate::types::{ClientId, TxId};

/// The different types of transaction. Only deposits and withdrawals carry
/// an amount; the dispute family refers to an earlier transaction's.
#[derive(Debug)]
pub enum TxType {
    /// Credits the client's account.
    Deposit {
        /// Non-negative amount (sources reject negatives).
        amount: Decimal,
    },
    /// Debits the client's account.
    Withdrawal {
        /// Non-negative amount (sources reject negatives).
        amount: Decimal,
    },
    /// Opens a dispute on transaction `id`.
    Dispute,
    /// Resolves the open dispute on transaction `id`.
    Resolve,
    /// Charges back the disputed transaction `id`, locking the account.
    Chargeback,
}

/// One input transaction.
#[derive(Debug)]
pub struct Tx {
    /// Transaction id. For a deposit or withdrawal it's the transaction's
    /// own id; for the dispute family, the id of the transaction referred to.
    id: TxId,
    /// Client associated with the transaction.
    client: ClientId,
    /// Transaction type.
    tx_type: TxType,
}

impl Tx {
    /// Builds a transaction. No validation happens here: the processor
    /// applies the rules.
    pub fn new(id: TxId, client: ClientId, tx_type: TxType) -> Self {
        Tx {
            id,
            client,
            tx_type,
        }
    }

    /// The transaction's own id for a deposit or withdrawal. For the dispute
    /// family, the id of the transaction it refers to.
    pub fn id(&self) -> TxId {
        self.id
    }

    /// The client that sent the transaction.
    pub fn client(&self) -> ClientId {
        self.client
    }

    /// What kind of transaction this is, with its amount if it has one.
    pub fn tx_type(&self) -> &TxType {
        &self.tx_type
    }
}
