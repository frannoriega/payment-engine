use rust_decimal::Decimal;

// `u16` per requirements
pub type ClientId = u16;
// `u32` per requirements;
pub type TxId = u32;

pub enum EntryType {
    Deposit,
    Withdrawal,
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
