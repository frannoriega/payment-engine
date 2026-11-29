//! What the engine routes and the processor applies.
//!
//! An [`Event`] is a [`Tx`] regrouped by effect: entries move money, disputes
//! act on an earlier entry. [`EventKind`] flattens both back into the five
//! input types, for logs and metric labels.

use crate::{
    transaction::{Tx, TxType},
    types::{ClientId, Dispute, DisputeType, Entry, EntryType, TxId},
};

/// One transaction, ready to route and process.
#[derive(Clone, Debug)]
pub enum Event {
    /// A deposit or withdrawal.
    Entry(Entry),
    /// A dispute, resolve or chargeback on an earlier entry.
    Dispute(Dispute),
}

impl Event {
    /// Converts a parsed transaction. Never fails: every [`TxType`] maps to
    /// exactly one event.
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

/// The five event types, flattened, for logs and metric labels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventKind {
    /// [`EntryType::Deposit`].
    Deposit,
    /// [`EntryType::Withdrawal`].
    Withdrawal,
    /// [`DisputeType::Dispute`].
    Dispute,
    /// [`DisputeType::Resolve`].
    Resolve,
    /// [`DisputeType::Chargeback`].
    Chargeback,
}

impl EventKind {
    /// Every kind, in declaration order, so `ALL[k.index()] == k`.
    pub const ALL: [EventKind; 5] = [
        EventKind::Deposit,
        EventKind::Withdrawal,
        EventKind::Dispute,
        EventKind::Resolve,
        EventKind::Chargeback,
    ];

    /// The input's `type` value, used as the `kind` log field and metric
    /// label.
    pub fn as_str(self) -> &'static str {
        match self {
            EventKind::Deposit => "deposit",
            EventKind::Withdrawal => "withdrawal",
            EventKind::Dispute => "dispute",
            EventKind::Resolve => "resolve",
            EventKind::Chargeback => "chargeback",
        }
    }

    /// `entry` (moves funds in or out) or `dispute` (acts on an earlier entry).
    pub fn family(self) -> &'static str {
        match self {
            EventKind::Deposit | EventKind::Withdrawal => "entry",
            _ => "dispute",
        }
    }

    /// Position in [`Self::ALL`], for per-kind arrays.
    pub fn index(self) -> usize {
        self as usize
    }
}

impl Event {
    /// Which of the five input types this event came from.
    pub fn kind(&self) -> EventKind {
        match self {
            Event::Entry(e) => match e.entry_type {
                EntryType::Deposit => EventKind::Deposit,
                EntryType::Withdrawal => EventKind::Withdrawal,
            },
            Event::Dispute(d) => match d.dispute_type {
                DisputeType::Dispute => EventKind::Dispute,
                DisputeType::Resolve => EventKind::Resolve,
                DisputeType::Chargeback => EventKind::Chargeback,
            },
        }
    }

    /// The transaction id: the entry's own, or the one a dispute refers to.
    pub fn id(&self) -> TxId {
        match self {
            Event::Entry(e) => e.id,
            Event::Dispute(d) => d.id,
        }
    }

    /// The client that sent the event. The router shards on this.
    pub fn client(&self) -> ClientId {
        match self {
            Event::Entry(e) => e.client,
            Event::Dispute(d) => d.client,
        }
    }
}
