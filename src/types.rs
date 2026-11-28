use rust_decimal::Decimal;

use crate::{ClientId, TxId};

pub enum EntryType {
    Deposit,
    Withdraw,
}

pub struct Entry {
    pub id: TxId,
    pub client: ClientId,
    pub amount: Decimal,
    pub entry_type: EntryType,
}

pub enum DisputeType {
    Dispute,
    Resolve,
    Chargeback,
}

pub struct Dispute {
    pub id: TxId,
    pub client: ClientId,
    pub dispute_type: DisputeType,
}
