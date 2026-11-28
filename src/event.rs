use crate::{
    transaction::{Tx, TxType},
    types::{Dispute, DisputeType, Entry, EntryType},
};

#[derive(Clone, Debug)]
pub enum Event {
    Entry(Entry),
    Dispute(Dispute),
}

impl Event {
    pub fn from(tx: Tx) -> Self {
        match tx.tx_type() {
            TxType::Deposit { amount } => Event::Entry(Entry {
                id: tx.id(),
                client: tx.client(),
                amount: *amount,
                entry_type: EntryType::Deposit,
            }),
            TxType::Withdrawal { amount } => Event::Entry(Entry {
                id: tx.id(),
                client: tx.client(),
                amount: *amount,
                entry_type: EntryType::Withdrawal,
            }),
            TxType::Dispute => Event::Dispute(Dispute {
                id: tx.id(),
                client: tx.client(),
                dispute_type: DisputeType::Dispute,
            }),
            TxType::Resolve => Event::Dispute(Dispute {
                id: tx.id(),
                client: tx.client(),
                dispute_type: DisputeType::Resolve,
            }),
            TxType::Chargeback => Event::Dispute(Dispute {
                id: tx.id(),
                client: tx.client(),
                dispute_type: DisputeType::Chargeback,
            }),
        }
    }
}
