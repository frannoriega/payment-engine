use crate::{
    transaction::{Tx, TxType},
    types::{ClientId, Dispute, DisputeType, Entry, EntryType, TxId},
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

/// The five event types, flattened, for logs and metric labels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventKind {
    Deposit,
    Withdrawal,
    Dispute,
    Resolve,
    Chargeback,
}

impl EventKind {
    pub const ALL: [EventKind; 5] = [
        EventKind::Deposit,
        EventKind::Withdrawal,
        EventKind::Dispute,
        EventKind::Resolve,
        EventKind::Chargeback,
    ];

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

    pub fn client(&self) -> ClientId {
        match self {
            Event::Entry(e) => e.client,
            Event::Dispute(d) => d.client,
        }
    }
}
