//! The engine's internal event payloads, split by what they do to an account.
//!
//! Parsed [`Tx`](crate::transaction::Tx)s are converted into these (through
//! [`Event`](crate::event::Event)) before processing. An [`Entry`] moves
//! money and is remembered so it can be disputed later. A [`Dispute`] only
//! points at an earlier entry by id.

use rust_decimal::Decimal;

/// Client identifier (`u16` per the spec).
pub type ClientId = u16;
/// Transaction identifier (`u32` per the spec). Globally unique across
/// deposits and withdrawals.
pub type TxId = u32;

/// Direction of an [`Entry`].
#[derive(Clone, Debug)]
pub enum EntryType {
    /// Credits `available`.
    Deposit,
    /// Debits `available`, if it holds enough.
    Withdrawal,
}

/// A deposit or withdrawal: the only events that move money in or out.
#[derive(Clone, Debug)]
pub struct Entry {
    /// This entry's own id, which later disputes refer to.
    pub id: TxId,
    /// Account the money moves in or out of.
    pub client: ClientId,
    /// Non-negative, at full input precision (rounded only on export).
    pub amount: Decimal,
    /// Deposit or withdrawal.
    pub entry_type: EntryType,
}

/// Step of the dispute lifecycle a [`Dispute`] event requests.
#[derive(Clone, Debug)]
pub enum DisputeType {
    /// Opens a dispute: the entry's amount moves from `available` to `held`.
    Dispute,
    /// Closes an open dispute in the client's favour: `held` goes back to
    /// `available`.
    Resolve,
    /// Closes an open dispute by reversing it: `held` is removed and the
    /// account is locked.
    Chargeback,
}

/// A claim on an earlier [`Entry`]. Carries no amount: it acts on the
/// referenced entry's.
#[derive(Clone, Debug)]
pub struct Dispute {
    /// Id of the entry being disputed, resolved or charged back.
    pub id: TxId,
    /// Client making the claim. Must be the entry's owner.
    pub client: ClientId,
    /// Which lifecycle step this is.
    pub dispute_type: DisputeType,
}
