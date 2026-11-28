use std::sync::Arc;

use anyhow::anyhow;
use dashmap::DashMap;

use crate::{
    ClientId, TxId, account::Account, event::Event, types::{self, Entry, EntryType},
};

struct EntryState {
    entry: Entry,
    disputed: bool,
}

#[derive(Default)]
pub struct EventProcessor {
    accounts: Arc<DashMap<ClientId, Account>>,
    entries: Arc<DashMap<TxId, EntryState>>,
}

impl EventProcessor {
    pub fn new() -> Self {
        Default::default()
    }

    pub fn process(&self, event: Event) -> Result<(), anyhow::Error> {
        match event {
            Event::Entry(entry) => {
                let id = entry.id;
                let client = entry.client;
                let mut account = self
                    .accounts
                    .entry(client)
                    .or_insert_with(|| Account::empty(client));
                if account.locked {
                    return Err(anyhow!(
                        "Cannot move funds from locked account of client {}",
                        client
                    ));
                }
                match entry.entry_type {
                    EntryType::Deposit => account.available += entry.amount,
                    EntryType::Withdraw => account.available -= entry.amount,
                }
                self.entries.insert(
                    id,
                    EntryState {
                        entry,
                        disputed: false,
                    },
                );
            }
            Event::Dispute(dispute) => {
                let id = dispute.id;
                let client = dispute.client;
                let mut account = self
                    .accounts
                    .entry(client)
                    .or_insert_with(|| Account::empty(client));
                let mut entry_state = self
                    .entries
                    .get_mut(&id)
                    .ok_or_else(|| anyhow!("Entry {} does not exist", id))?;
                let amount = entry_state.entry.amount;
                match dispute.dispute_type {
                    types::DisputeType::Dispute => {
                        entry_state.disputed = true;
                        account.available -= amount;
                        account.held += amount;
                    }
                    types::DisputeType::Resolve => {
                        entry_state.disputed = false;
                        account.available += amount;
                        account.held -= amount;
                    },
                    types::DisputeType::Chargeback => {
                        entry_state.disputed = false;
                        account.held -= amount;
                        account.locked = true
                    },
                }
            }
        }
        Ok(())
    }
}
