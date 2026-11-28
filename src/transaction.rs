use rust_decimal::Decimal;

use crate::types::{ClientId, TxId};

/// The different type of transactions that can occur
pub enum TxType {
    Deposit { amount: Decimal },
    Withdrawal { amount: Decimal },
    Dispute,
    Resolve,
    Chargeback
}

pub struct Tx {
    /// Transaction ID
    // `u32` per requirements
    id: TxId,
    /// Client associated with the transaction
    client: ClientId,
    /// Transaction type
    tx_type: TxType,
}

impl Tx {
    pub fn new(id: TxId, client: ClientId, tx_type: TxType) -> Self {
        Tx {
            id,
            client,
            tx_type
        }
    }

    pub fn id(&self) -> TxId {
        self.id
    }

    pub fn client(&self) -> ClientId {
        self.client
    }

    pub fn tx_type(&self) -> &TxType {
        &self.tx_type
    }

    pub fn amount(&self) -> Option<Decimal> {
        match self.tx_type {
            TxType::Deposit { amount } => Some(amount),
            TxType::Withdrawal { amount } => Some(amount),
            _ => None
        }
    }
}
