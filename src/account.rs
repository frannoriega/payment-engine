//! A client's balances.

use rust_decimal::Decimal;

use crate::types::ClientId;

/// The state of one client's account, at full precision.
///
/// `total` isn't stored: it's always `available + held`, and the export
/// computes it from the rounded parts so the printed row adds up exactly.
///
/// `Copy` because it's small, which saves explicit clones when taking
/// snapshots.
#[derive(Copy, Clone)]
pub struct Account {
    /// Owner of the account.
    pub client: ClientId,
    /// Funds that can be withdrawn. Can go negative when a dispute holds
    /// funds that were already spent.
    pub available: Decimal,
    /// Funds frozen by open disputes. Never negative.
    pub held: Decimal,
    /// Set by a chargeback, and never cleared. A locked account rejects
    /// every later transaction.
    pub locked: bool,
}

impl Account {
    /// A new account with zero balances, unlocked.
    pub fn empty(client: ClientId) -> Self {
        Account {
            client,
            available: Default::default(),
            held: Default::default(),
            locked: Default::default(),
        }
    }
}
