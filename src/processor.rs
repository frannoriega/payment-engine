//! The transaction rules: how each event changes one client's account.
//!
//! [`EventProcessor`] is plain sequential state with no I/O and no
//! concurrency, so every rule can be unit-tested and checked against a
//! reference model in isolation. [`crate::engine`] runs one per shard.
//!
//! Effects on the account (`amount` is the referenced entry's):
//!
//! | Event      | `available` | `held`    | Requires                          |
//! |------------|-------------|-----------|-----------------------------------|
//! | deposit    | `+ amount`  |           | new id                            |
//! | withdrawal | `- amount`  |           | new id, `amount <= available`     |
//! | dispute    | `- amount`  | `+ amount`| entry undisputed                  |
//! | resolve    | `+ amount`  | `- amount`| entry disputed                    |
//! | chargeback |             | `- amount`| entry disputed; locks the account |
//!
//! Every event also requires an unlocked account, and a dispute-family event
//! must come from the client that owns the entry. Anything that fails a
//! check is rejected with a [`Rejection`] and changes nothing.
//!
//! Balances are `rust_decimal::Decimal`, whose `+` and `-` panic past
//! about ±7.9e28. Every update goes through `checked_add`/`checked_sub`
//! and is committed only once all of them succeed, so an event that would
//! overflow is rejected with [`Rejection::Overflow`] instead of panicking
//! the worker (and losing every other client's output with it).
//!
//! A deposit is also rejected if it would push `available + held` past
//! `Decimal::MAX`. Deposits are the only events that raise that sum, so
//! the exported `total` always fits.

use std::collections::{HashMap, hash_map::Entry as Slot};

use crate::{
    account::Account,
    event::Event,
    types::{ClientId, DisputeType, Entry, EntryType, TxId},
};

/// Why an event was rejected. Rejected events leave every account untouched.
///
/// The transaction id and client aren't repeated here: whoever reports the
/// rejection already has the event, so it logs them as separate fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Rejection {
    /// A deposit or withdrawal reused an id that was already taken.
    #[error("transaction id is already in use")]
    DuplicateId,
    /// The account was locked by an earlier chargeback.
    #[error("account is locked")]
    AccountLocked,
    /// A withdrawal asked for more than `available`.
    #[error("insufficient available funds")]
    InsufficientFunds,
    /// A dispute-family event referred to an id no entry has.
    #[error("referenced transaction does not exist")]
    UnknownTx,
    /// A dispute-family event referred to another client's entry.
    #[error("referenced transaction belongs to client {owner}")]
    ForeignTx {
        /// The client that owns the referenced entry.
        owner: ClientId,
    },
    /// A dispute-family event referred to a withdrawal that was refused.
    #[error("referenced transaction was rejected and cannot be disputed")]
    RejectedTx,
    /// A dispute on an entry that is disputed now, or was settled before.
    #[error("transaction is already disputed or was settled")]
    AlreadyDisputed,
    /// A resolve or chargeback on an entry with no open dispute.
    #[error("transaction is not under dispute")]
    NotDisputed,
    /// Applying the event would push a balance past what `Decimal` can hold.
    #[error("balance would overflow")]
    Overflow,
}

impl Rejection {
    /// Short, fixed label for metrics (`reason="..."`): bounded cardinality,
    /// unlike the message, which may carry a client id.
    pub fn label(self) -> &'static str {
        match self {
            Rejection::DuplicateId => "duplicate_id",
            Rejection::AccountLocked => "account_locked",
            Rejection::InsufficientFunds => "insufficient_funds",
            Rejection::UnknownTx => "unknown_tx",
            Rejection::ForeignTx { .. } => "foreign_tx",
            Rejection::RejectedTx => "rejected_tx",
            Rejection::AlreadyDisputed => "already_disputed",
            Rejection::NotDisputed => "not_disputed",
            Rejection::Overflow => "overflow",
        }
    }
}

/// Where an entry is in the dispute lifecycle. It only moves forward:
/// `Undisputed -> Disputed -> Resolved | Chargedback`.
#[derive(Clone, Copy, PartialEq)]
enum DisputedState {
    /// Applied, and open to a dispute.
    Undisputed,
    /// Under dispute: its amount sits in `held`.
    Disputed,
    /// Dispute resolved. Final: can't be disputed again.
    Resolved,
    /// Charged back. Final, and the account is locked.
    Chargedback,
    /// An entry refused by a rule (locked account, insufficient funds,
    /// overflow). It's kept only so its id stays used up; it moved no money
    /// and can't be disputed.
    Rejected,
}

/// A remembered entry, so later disputes can find its owner and amount.
struct EntryState {
    /// The original deposit or withdrawal.
    entry: Entry,
    /// Its place in the dispute lifecycle.
    disputed: DisputedState,
}

/// Applies events to accounts, one at a time and in order.
///
/// Not shared between threads: to process in parallel, give each worker its
/// own processor and a disjoint set of clients (see [`crate::engine`]).
#[derive(Default)]
pub struct EventProcessor {
    /// Every client this processor has seen, created on first contact.
    accounts: HashMap<ClientId, Account>,
    /// Every deposit and withdrawal by id, including rejected ones (so their
    /// ids stay used up). Grows with the input.
    entries: HashMap<TxId, EntryState>,
}

impl EventProcessor {
    /// An empty processor: no accounts, no entries.
    pub fn new() -> Self {
        Default::default()
    }

    /// Snapshot of every account this processor has seen.
    pub fn accounts(&self) -> Vec<Account> {
        self.accounts.values().copied().collect()
    }

    /// Accounts this processor holds.
    pub fn account_count(&self) -> usize {
        self.accounts.len()
    }

    /// Entries (deposits and withdrawals) kept for future disputes. This is
    /// what grows with the input, so it's the processor's memory footprint.
    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }

    /// Applies one event (see the module docs for the rules).
    ///
    /// On `Err`, no balance changes. The exceptions are bookkeeping: the
    /// client's account is created if it's new (so it's still listed with
    /// zero balances), and an entry that is rejected (locked account,
    /// insufficient funds, overflow) is remembered so its id stays used up.
    /// Only a duplicate id leaves no trace.
    pub fn process(&mut self, event: Event) -> Result<(), Rejection> {
        match event {
            Event::Entry(entry) => {
                let slot = match self.entries.entry(entry.id) {
                    Slot::Occupied(_) => return Err(Rejection::DuplicateId),
                    Slot::Vacant(slot) => slot,
                };
                let client = entry.client;
                let account = self
                    .accounts
                    .entry(client)
                    .or_insert_with(|| Account::empty(client));
                let available = match entry.entry_type {
                    _ if account.locked => Err(Rejection::AccountLocked),
                    // `total` must fit too, so the export can print it.
                    EntryType::Deposit => (account.available + account.held)
                        .checked_add(entry.amount)
                        .and_then(|_| account.available.checked_add(entry.amount))
                        .ok_or(Rejection::Overflow),
                    EntryType::Withdrawal if entry.amount > account.available => {
                        Err(Rejection::InsufficientFunds)
                    }
                    // Can't overflow: 0 <= amount <= available.
                    EntryType::Withdrawal => Ok(account.available - entry.amount),
                };
                let available = match available {
                    Ok(available) => available,
                    Err(rejection) => {
                        // Record it anyway so its id is used up.
                        slot.insert(EntryState {
                            entry,
                            disputed: DisputedState::Rejected,
                        });
                        return Err(rejection);
                    }
                };
                account.available = available;
                slot.insert(EntryState {
                    entry,
                    disputed: DisputedState::Undisputed,
                });
            }
            Event::Dispute(dispute) => {
                let client = dispute.client;
                let entry_state = self
                    .entries
                    .get_mut(&dispute.id)
                    .ok_or(Rejection::UnknownTx)?;
                let owner = entry_state.entry.client;
                if owner != client {
                    return Err(Rejection::ForeignTx { owner });
                }
                if entry_state.disputed == DisputedState::Rejected {
                    return Err(Rejection::RejectedTx);
                }
                let account = self
                    .accounts
                    .entry(client)
                    .or_insert_with(|| Account::empty(client));
                if account.locked {
                    return Err(Rejection::AccountLocked);
                }
                let amount = entry_state.entry.amount;
                let (available, held) = (account.available, account.held);
                let overflow = || Rejection::Overflow;
                // Work out the new state and balances first; commit only if
                // every step succeeded, so a rejection changes nothing.
                let (next, available, held) = match dispute.dispute_type {
                    DisputeType::Dispute => {
                        if entry_state.disputed != DisputedState::Undisputed {
                            return Err(Rejection::AlreadyDisputed);
                        }
                        (
                            DisputedState::Disputed,
                            available.checked_sub(amount).ok_or_else(overflow)?,
                            held.checked_add(amount).ok_or_else(overflow)?,
                        )
                    }
                    DisputeType::Resolve => {
                        if entry_state.disputed != DisputedState::Disputed {
                            return Err(Rejection::NotDisputed);
                        }
                        (
                            DisputedState::Resolved,
                            available.checked_add(amount).ok_or_else(overflow)?,
                            held.checked_sub(amount).ok_or_else(overflow)?,
                        )
                    }
                    DisputeType::Chargeback => {
                        if entry_state.disputed != DisputedState::Disputed {
                            return Err(Rejection::NotDisputed);
                        }
                        (
                            DisputedState::Chargedback,
                            available,
                            held.checked_sub(amount).ok_or_else(overflow)?,
                        )
                    }
                };
                entry_state.disputed = next;
                account.available = available;
                account.held = held;
                if next == DisputedState::Chargedback {
                    account.locked = true;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    //! Tests for [`EventProcessor`].
    //!
    //! Two layers:
    //! - unit tests, one per edge case, so a failure names the broken rule;
    //! - property tests (`#[proptest]` from `test-strategy`) that run random
    //!   streams of operations, with ids and clients drawn from small pools so
    //!   duplicates, cross-client disputes and post-chargeback activity come up
    //!   all the time.
    //!
    //! The end-to-end run of `samples/transactions.csv` lives in
    //! `export/csv.rs`, since the expected file is rounded output.
    //!
    //! Rules assumed (from the journal): a rejected transaction leaves state
    //! untouched; a dispute may push `available` below zero; anything touching a
    //! locked account is rejected; a transaction that was resolved or charged back
    //! can't be disputed again.

    use std::{
        collections::{BTreeMap, HashMap},
        ops::Range,
    };

    use proptest::{collection::vec, prelude::*};
    use rust_decimal::Decimal;
    use test_strategy::{Arbitrary, proptest};

    use super::{EventProcessor, Rejection};
    use crate::{
        event::Event,
        types::{ClientId, Dispute, DisputeType, Entry, EntryType, TxId},
    };

    // ---------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
    struct Balance {
        available: Decimal,
        held: Decimal,
        locked: bool,
    }

    impl Balance {
        fn total(&self) -> Decimal {
            self.available + self.held
        }
    }

    fn d(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    fn bal(available: &str, held: &str, locked: bool) -> Balance {
        Balance {
            available: d(available),
            held: d(held),
            locked,
        }
    }

    /// Balance of `client`; a client the processor never saw counts as empty.
    fn balance(p: &EventProcessor, client: ClientId) -> Balance {
        p.accounts
            .get(&client)
            .map(|a| Balance {
                available: a.available,
                held: a.held,
                locked: a.locked,
            })
            .unwrap_or_default()
    }

    fn entry(client: ClientId, id: TxId, amount: Decimal, entry_type: EntryType) -> Event {
        Event::Entry(Entry {
            id,
            client,
            amount,
            entry_type,
        })
    }

    fn dep(client: ClientId, id: TxId, amount: &str) -> Event {
        entry(client, id, d(amount), EntryType::Deposit)
    }

    fn wd(client: ClientId, id: TxId, amount: &str) -> Event {
        entry(client, id, d(amount), EntryType::Withdrawal)
    }

    fn claim(client: ClientId, id: TxId, dispute_type: DisputeType) -> Event {
        Event::Dispute(Dispute {
            id,
            client,
            dispute_type,
        })
    }

    fn dispute(client: ClientId, id: TxId) -> Event {
        claim(client, id, DisputeType::Dispute)
    }

    fn resolve(client: ClientId, id: TxId) -> Event {
        claim(client, id, DisputeType::Resolve)
    }

    fn chargeback(client: ClientId, id: TxId) -> Event {
        claim(client, id, DisputeType::Chargeback)
    }

    /// Feeds events that are all expected to be accepted.
    fn accept_all(p: &mut EventProcessor, events: impl IntoIterator<Item = Event>) {
        for (i, e) in events.into_iter().enumerate() {
            if let Err(err) = p.process(e) {
                panic!("setup event #{i} was rejected: {err:#}");
            }
        }
    }

    fn rejects(p: &mut EventProcessor, e: Event) {
        assert!(
            p.process(e).is_err(),
            "event was accepted but should be rejected"
        );
    }

    // ---------------------------------------------------------------------------
    // 1. Repeated transaction ids
    // ---------------------------------------------------------------------------

    #[test]
    fn repeated_deposit_id_for_same_client_is_rejected() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10")]);
        rejects(&mut p, dep(1, 1, "5"));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    #[test]
    fn repeated_id_from_another_client_is_rejected() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10")]);
        rejects(&mut p, dep(2, 1, "5"));
        rejects(&mut p, wd(2, 1, "1"));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
        assert_eq!(balance(&p, 2), Balance::default());
    }

    #[test]
    fn withdrawal_reusing_a_deposit_id_is_rejected() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10")]);
        rejects(&mut p, wd(1, 1, "3"));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    #[test]
    fn dispute_carries_the_id_of_an_existing_tx_and_is_not_a_duplicate() {
        // Dispute/resolve/chargeback point *at* an existing id; they must not be
        // mistaken for a repeated id.
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10"), dispute(1, 1)]);
        assert_eq!(balance(&p, 1), bal("0", "10", false));
    }

    #[test]
    fn rejected_withdrawal_consumes_its_id() {
        // A withdrawal refused for insufficient funds still uses up its id, and
        // can't be disputed since it never moved any money.
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "5")]);
        rejects(&mut p, wd(1, 2, "10"));
        rejects(&mut p, dispute(1, 2));
        rejects(&mut p, dep(1, 2, "1"));
        rejects(&mut p, dep(2, 2, "1"));
        assert_eq!(balance(&p, 1), bal("5", "0", false));
        assert_eq!(balance(&p, 2), Balance::default());
    }

    // ---------------------------------------------------------------------------
    // 2. Disputing a transaction that's already disputed
    // ---------------------------------------------------------------------------

    #[test]
    fn disputing_an_already_disputed_tx_is_rejected() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10"), dispute(1, 1)]);
        rejects(&mut p, dispute(1, 1));
        // Held once, not twice.
        assert_eq!(balance(&p, 1), bal("0", "10", false));
    }

    // ---------------------------------------------------------------------------
    // 3. Dispute/resolve/chargeback after the tx was resolved or charged back
    // ---------------------------------------------------------------------------

    #[test]
    fn any_claim_on_a_resolved_tx_is_rejected() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10"), dispute(1, 1), resolve(1, 1)]);
        rejects(&mut p, resolve(1, 1));
        rejects(&mut p, chargeback(1, 1));
        rejects(&mut p, dispute(1, 1));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    #[test]
    fn any_claim_on_a_charged_back_tx_is_rejected() {
        let mut p = EventProcessor::new();
        accept_all(
            &mut p,
            [
                dep(1, 1, "10"),
                dep(1, 2, "5"),
                dispute(1, 1),
                chargeback(1, 1),
            ],
        );
        let after = bal("5", "0", true);
        assert_eq!(balance(&p, 1), after);
        rejects(&mut p, dispute(1, 1));
        rejects(&mut p, resolve(1, 1));
        rejects(&mut p, chargeback(1, 1));
        assert_eq!(balance(&p, 1), after);
    }

    // ---------------------------------------------------------------------------
    // 4. Activity for a client after a chargeback (locked account)
    // ---------------------------------------------------------------------------

    #[test]
    fn locked_account_rejects_new_entries() {
        let mut p = EventProcessor::new();
        accept_all(
            &mut p,
            [
                dep(1, 1, "10"),
                dep(1, 2, "5"),
                dispute(1, 1),
                chargeback(1, 1),
            ],
        );
        rejects(&mut p, dep(1, 3, "100"));
        rejects(&mut p, wd(1, 4, "1"));
        assert_eq!(balance(&p, 1), bal("5", "0", true));
    }

    #[test]
    fn locked_account_rejects_new_disputes() {
        let mut p = EventProcessor::new();
        accept_all(
            &mut p,
            [
                dep(1, 1, "10"),
                dep(1, 2, "5"),
                dispute(1, 1),
                chargeback(1, 1),
            ],
        );
        rejects(&mut p, dispute(1, 2));
        assert_eq!(balance(&p, 1), bal("5", "0", true));
    }

    #[test]
    fn funds_still_held_when_account_locks_cannot_be_released() {
        // Current behaviour: tx 2 is mid-dispute when tx 1's chargeback locks the
        // account, so its 5 stay in `held` for good. Worth a product decision.
        let mut p = EventProcessor::new();
        accept_all(
            &mut p,
            [
                dep(1, 1, "10"),
                dep(1, 2, "5"),
                dispute(1, 1),
                dispute(1, 2),
                chargeback(1, 1),
            ],
        );
        rejects(&mut p, resolve(1, 2));
        rejects(&mut p, chargeback(1, 2));
        assert_eq!(balance(&p, 1), bal("0", "5", true));
    }

    #[test]
    fn id_rejected_on_a_locked_account_is_used_up() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10"), dispute(1, 1), chargeback(1, 1)]);
        assert_eq!(p.process(dep(1, 99, "1")), Err(Rejection::AccountLocked));
        assert_eq!(p.process(dep(2, 99, "1")), Err(Rejection::DuplicateId));
        assert_eq!(p.process(dispute(1, 99)), Err(Rejection::RejectedTx));
        assert_eq!(balance(&p, 2), Balance::default());
    }

    #[test]
    fn locking_one_account_does_not_affect_others() {
        let mut p = EventProcessor::new();
        accept_all(
            &mut p,
            [
                dep(1, 1, "10"),
                dep(2, 2, "7"),
                dispute(1, 1),
                chargeback(1, 1),
                dep(2, 3, "3"),
                wd(2, 4, "2"),
            ],
        );
        assert_eq!(balance(&p, 2), bal("8", "0", false));
    }

    // ---------------------------------------------------------------------------
    // 5. A client disputing another client's transaction
    // ---------------------------------------------------------------------------

    #[test]
    fn client_cannot_dispute_another_clients_tx() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10"), dep(2, 2, "4")]);
        rejects(&mut p, dispute(2, 1));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
        assert_eq!(balance(&p, 2), bal("4", "0", false));
    }

    #[test]
    fn client_cannot_resolve_or_chargeback_another_clients_dispute() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10"), dispute(1, 1)]);
        rejects(&mut p, resolve(2, 1));
        rejects(&mut p, chargeback(2, 1));
        assert_eq!(balance(&p, 1), bal("0", "10", false));
        assert_eq!(balance(&p, 2), Balance::default());
        // The rightful owner can still settle it.
        accept_all(&mut p, [resolve(1, 1)]);
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    // ---------------------------------------------------------------------------
    // 6. Withdrawing more than available
    // ---------------------------------------------------------------------------

    #[test]
    fn withdrawal_over_available_is_rejected() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10")]);
        rejects(&mut p, wd(1, 2, "10.0001"));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    #[test]
    fn withdrawal_of_exactly_available_is_accepted() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10"), wd(1, 2, "10")]);
        assert_eq!(balance(&p, 1), bal("0", "0", false));
    }

    #[test]
    fn withdrawal_from_unknown_client_is_rejected() {
        let mut p = EventProcessor::new();
        rejects(&mut p, wd(1, 1, "1"));
        assert_eq!(balance(&p, 1), Balance::default());
    }

    #[test]
    fn held_funds_cannot_be_withdrawn() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10"), dep(1, 2, "3"), dispute(1, 1)]);
        rejects(&mut p, wd(1, 3, "4"));
        accept_all(&mut p, [wd(1, 4, "3")]);
        assert_eq!(balance(&p, 1), bal("0", "10", false));
    }

    // ---------------------------------------------------------------------------
    // Extra edge cases
    // ---------------------------------------------------------------------------

    #[test]
    fn claims_on_unknown_tx_are_rejected() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10")]);
        rejects(&mut p, dispute(1, 42));
        rejects(&mut p, resolve(1, 42));
        rejects(&mut p, chargeback(1, 42));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    #[test]
    fn resolve_or_chargeback_without_dispute_is_rejected() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10")]);
        rejects(&mut p, resolve(1, 1));
        rejects(&mut p, chargeback(1, 1));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    #[test]
    fn dispute_can_push_available_negative() {
        // Journal: if the funds were already spent, available goes negative.
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10"), wd(1, 2, "8"), dispute(1, 1)]);
        assert_eq!(balance(&p, 1), bal("-8", "10", false));
        // And a chargeback leaves the client in debt.
        accept_all(&mut p, [chargeback(1, 1)]);
        assert_eq!(balance(&p, 1), bal("-8", "0", true));
    }

    #[test]
    fn disputing_a_withdrawal_holds_its_amount() {
        // The spec's dispute rule, applied literally: same arithmetic as a
        // deposit (available -= amount, held += amount, total unchanged). In a
        // real system a disputed withdrawal would rather be a provisional
        // *credit* (see README). This test pins the literal rule.
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10"), wd(1, 2, "4"), dispute(1, 2)]);
        assert_eq!(balance(&p, 1), bal("2", "4", false));
    }

    #[test]
    fn resolve_restores_the_pre_dispute_balance() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "10"), dep(1, 2, "2.5")]);
        let before = balance(&p, 1);
        accept_all(&mut p, [dispute(1, 1), resolve(1, 1)]);
        assert_eq!(balance(&p, 1), before);
    }

    #[test]
    fn four_decimal_precision_is_exact() {
        let mut p = EventProcessor::new();
        accept_all(
            &mut p,
            [dep(1, 1, "0.1"), dep(1, 2, "0.2"), dep(1, 3, "0.0001")],
        );
        assert_eq!(balance(&p, 1).available, d("0.3001"));
        accept_all(&mut p, [wd(1, 4, "0.3001")]);
        assert_eq!(balance(&p, 1).available, Decimal::ZERO);
    }

    #[test]
    fn zero_amount_deposit_is_accepted() {
        // Current behaviour; pins it so a change is a deliberate one.
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, "0")]);
        assert_eq!(balance(&p, 1), Balance::default());
    }

    // ---------------------------------------------------------------------------
    // Overflow: `Decimal` arithmetic panics past ~7.9e28, so every balance
    // update is checked and an overflowing event is rejected, changing nothing.
    // ---------------------------------------------------------------------------

    /// `Decimal::MAX` as an input string, as the parser would produce it.
    const MAX: &str = "79228162514264337593543950335";

    fn rejects_with(p: &mut EventProcessor, e: Event, expected: Rejection) {
        assert_eq!(p.process(e), Err(expected));
    }

    #[test]
    fn deposit_that_would_overflow_available_is_rejected() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, MAX), dep(2, 2, "5")]);
        rejects_with(&mut p, dep(1, 3, "1"), Rejection::Overflow);
        assert_eq!(balance(&p, 1), bal(MAX, "0", false));
        // Other clients are unaffected and keep working.
        accept_all(&mut p, [dep(2, 4, "1")]);
        assert_eq!(balance(&p, 2), bal("6", "0", false));
    }

    #[test]
    fn overflowing_deposit_uses_up_its_id_and_cannot_be_disputed() {
        // Same treatment as a withdrawal refused for insufficient funds.
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, MAX)]);
        rejects_with(&mut p, dep(1, 2, "1"), Rejection::Overflow);
        rejects_with(&mut p, dep(1, 2, "1"), Rejection::DuplicateId);
        rejects_with(&mut p, dispute(1, 2), Rejection::RejectedTx);
        assert_eq!(balance(&p, 1), bal(MAX, "0", false));
    }

    #[test]
    fn withdrawal_down_from_max_is_fine() {
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, MAX), wd(1, 2, MAX)]);
        assert_eq!(balance(&p, 1), bal("0", "0", false));
    }

    #[test]
    fn dispute_that_would_overflow_held_is_rejected() {
        // No single balance is ever past MAX until the second dispute, which
        // would need held = 2 * MAX.
        let mut p = EventProcessor::new();
        accept_all(
            &mut p,
            [dep(1, 1, MAX), wd(1, 2, MAX), dep(1, 3, MAX), dispute(1, 1)],
        );
        assert_eq!(balance(&p, 1), bal("0", MAX, false));
        rejects_with(&mut p, dispute(1, 3), Rejection::Overflow);
        assert_eq!(balance(&p, 1), bal("0", MAX, false));
        // The entry was left undisputed: it can't be resolved...
        rejects_with(&mut p, resolve(1, 3), Rejection::NotDisputed);
        // ...and once room is made, the same dispute goes through.
        accept_all(&mut p, [resolve(1, 1), wd(1, 4, MAX), dispute(1, 3)]);
        assert_eq!(balance(&p, 1), bal(&format!("-{MAX}"), MAX, false));
    }

    #[test]
    fn deposit_that_would_overflow_total_is_rejected() {
        // `available` alone would fit (0 + 1), but `total` would be MAX + 1,
        // which the export couldn't print.
        let mut p = EventProcessor::new();
        accept_all(&mut p, [dep(1, 1, MAX), dispute(1, 1)]);
        assert_eq!(balance(&p, 1), bal("0", MAX, false));
        rejects_with(&mut p, dep(1, 2, "1"), Rejection::Overflow);
        assert_eq!(balance(&p, 1), bal("0", MAX, false));
        // Which also keeps a later resolve from overflowing `available`.
        accept_all(&mut p, [resolve(1, 1)]);
        assert_eq!(balance(&p, 1), bal(MAX, "0", false));
    }

    // ---------------------------------------------------------------------------
    // Property tests
    // ---------------------------------------------------------------------------

    /// Small pools on purpose: they make collisions (repeated ids, cross-client
    /// claims, activity on locked accounts) common rather than rare.
    const CLIENTS: Range<ClientId> = 0..5;
    const TX_IDS: Range<TxId> = 0..40;

    fn amount() -> impl Strategy<Value = Decimal> {
        // 0.0000 ..= 50.0000, four decimals.
        (0i64..=500_000).prop_map(|n| Decimal::new(n, 4))
    }

    /// Who a dispute-family event claims to be. By default it's the tx's owner, so
    /// most claims are valid; `foreign` sends it as an arbitrary client instead.
    #[derive(Debug, Clone, Arbitrary)]
    struct Claimant {
        #[strategy(TX_IDS)]
        tx: TxId,
        #[strategy(proptest::bool::weighted(0.15))]
        foreign: bool,
        #[strategy(CLIENTS)]
        client: ClientId,
    }

    #[derive(Debug, Clone, Arbitrary)]
    enum Op {
        #[weight(5)]
        Deposit {
            #[strategy(CLIENTS)]
            client: ClientId,
            #[strategy(TX_IDS)]
            tx: TxId,
            #[strategy(amount())]
            amount: Decimal,
        },
        #[weight(4)]
        Withdrawal {
            #[strategy(CLIENTS)]
            client: ClientId,
            #[strategy(TX_IDS)]
            tx: TxId,
            #[strategy(amount())]
            amount: Decimal,
        },
        #[weight(3)]
        Dispute(Claimant),
        #[weight(2)]
        Resolve(Claimant),
        #[weight(1)]
        Chargeback(Claimant),
    }

    impl Op {
        /// `owner` looks up who owns a recorded tx, so claims can target the owner.
        fn to_event(&self, owner: impl Fn(TxId) -> Option<ClientId>) -> Event {
            let claimant = |c: &Claimant| match owner(c.tx) {
                Some(o) if !c.foreign => o,
                _ => c.client,
            };
            match self {
                Op::Deposit { client, tx, amount } => {
                    entry(*client, *tx, *amount, EntryType::Deposit)
                }
                Op::Withdrawal { client, tx, amount } => {
                    entry(*client, *tx, *amount, EntryType::Withdrawal)
                }
                Op::Dispute(c) => dispute(claimant(c), c.tx),
                Op::Resolve(c) => resolve(claimant(c), c.tx),
                Op::Chargeback(c) => chargeback(claimant(c), c.tx),
            }
        }
    }

    fn snapshot(p: &EventProcessor) -> BTreeMap<ClientId, Balance> {
        CLIENTS.map(|c| (c, balance(p, c))).collect()
    }

    /// A deliberately plain reference implementation of the rules.
    #[derive(Default)]
    struct Model {
        accounts: BTreeMap<ClientId, Balance>,
        txs: HashMap<TxId, ModelTx>,
    }

    #[derive(Clone, Copy, PartialEq)]
    enum State {
        Ok,
        Disputed,
        Settled,  // resolved or charged back: final
        Rejected, // entry refused (locked, funds): id used up, not disputable
    }

    struct ModelTx {
        client: ClientId,
        amount: Decimal,
        state: State,
    }

    impl Model {
        fn owner(&self, tx: TxId) -> Option<ClientId> {
            self.txs.get(&tx).map(|t| t.client)
        }

        /// Applies `event`; returns whether it was accepted.
        fn apply(&mut self, event: &Event) -> bool {
            match event {
                Event::Entry(e) => {
                    if self.txs.contains_key(&e.id) {
                        return false;
                    }
                    let acc = self.accounts.entry(e.client).or_default();
                    match e.entry_type {
                        _ if acc.locked
                            || (matches!(e.entry_type, EntryType::Withdrawal)
                                && e.amount > acc.available) =>
                        {
                            self.txs.insert(
                                e.id,
                                ModelTx {
                                    client: e.client,
                                    amount: e.amount,
                                    state: State::Rejected,
                                },
                            );
                            return false;
                        }
                        EntryType::Deposit => acc.available += e.amount,
                        EntryType::Withdrawal => acc.available -= e.amount,
                    }
                    self.txs.insert(
                        e.id,
                        ModelTx {
                            client: e.client,
                            amount: e.amount,
                            state: State::Ok,
                        },
                    );
                    true
                }
                Event::Dispute(c) => {
                    let Some(tx) = self.txs.get_mut(&c.id) else {
                        return false;
                    };
                    if tx.client != c.client {
                        return false;
                    }
                    let acc = self.accounts.entry(c.client).or_default();
                    if acc.locked {
                        return false;
                    }
                    match (&c.dispute_type, tx.state) {
                        (DisputeType::Dispute, State::Ok) => {
                            acc.available -= tx.amount;
                            acc.held += tx.amount;
                            tx.state = State::Disputed;
                        }
                        (DisputeType::Resolve, State::Disputed) => {
                            acc.available += tx.amount;
                            acc.held -= tx.amount;
                            tx.state = State::Settled;
                        }
                        (DisputeType::Chargeback, State::Disputed) => {
                            acc.held -= tx.amount;
                            acc.locked = true;
                            tx.state = State::Settled;
                        }
                        _ => return false,
                    }
                    true
                }
            }
        }
    }

    /// The processor accepts/rejects exactly what the reference model does, and
    /// every balance agrees after every step.
    #[proptest(cases = 512)]
    fn processor_matches_reference_model(#[strategy(vec(any::<Op>(), 1..200))] ops: Vec<Op>) {
        let mut p = EventProcessor::new();
        let mut model = Model::default();
        for (step, op) in ops.iter().enumerate() {
            // `Event` isn't `Clone`: build it twice, both before the model mutates.
            let for_model = op.to_event(|tx| model.owner(tx));
            let for_processor = op.to_event(|tx| model.owner(tx));
            let expected = model.apply(&for_model);
            let actual = p.process(for_processor);
            prop_assert_eq!(
                actual.is_ok(),
                expected,
                "step {}: {:?} -> {:?}",
                step,
                op,
                actual.err()
            );
            for c in CLIENTS {
                let want = model.accounts.get(&c).copied().unwrap_or_default();
                prop_assert_eq!(
                    balance(&p, c),
                    want,
                    "step {}: client {} after {:?}",
                    step,
                    c,
                    op
                );
            }
        }
    }

    /// Invariants that need no reference model, only the processor's own answers:
    /// - a rejected event changes nothing;
    /// - `held` is never negative;
    /// - an accepted withdrawal never overdraws `available`;
    /// - money is conserved: total = deposits - withdrawals - chargebacks;
    /// - once locked, an account never changes again.
    #[proptest(cases = 512)]
    fn invariants_hold_for_any_stream(#[strategy(vec(any::<Op>(), 1..200))] ops: Vec<Op>) {
        let mut p = EventProcessor::new();
        // Accepted entries: tx -> (client, signed amount).
        let mut ledger: HashMap<TxId, (ClientId, Decimal)> = HashMap::new();
        let mut expected_total: BTreeMap<ClientId, Decimal> = BTreeMap::new();
        let mut frozen: BTreeMap<ClientId, Balance> = BTreeMap::new();

        for (step, op) in ops.iter().enumerate() {
            let event = op.to_event(|tx| ledger.get(&tx).map(|(c, _)| *c));
            let before = snapshot(&p);
            // Capture what we need before `event` is moved into the processor.
            let (client, id, kind) = match &event {
                Event::Entry(e) => (
                    e.client,
                    e.id,
                    Some((e.amount, matches!(e.entry_type, EntryType::Deposit))),
                ),
                Event::Dispute(c) => (c.client, c.id, None),
            };
            let is_chargeback = matches!(&event, Event::Dispute(c) if matches!(c.dispute_type, DisputeType::Chargeback));
            let accepted = p.process(event).is_ok();
            let after = snapshot(&p);

            if !accepted {
                prop_assert_eq!(
                    &after,
                    &before,
                    "step {}: rejected {:?} changed state",
                    step,
                    op
                );
                continue;
            }
            match kind {
                Some((amount, true)) => {
                    ledger.insert(id, (client, amount));
                    *expected_total.entry(client).or_default() += amount;
                }
                Some((amount, false)) => {
                    prop_assert!(
                        amount <= before[&client].available,
                        "step {}: overdraft {:?}",
                        step,
                        op
                    );
                    ledger.insert(id, (client, amount));
                    *expected_total.entry(client).or_default() -= amount;
                }
                None if is_chargeback => {
                    *expected_total.entry(client).or_default() -= ledger[&id].1;
                }
                None => {}
            }

            for c in CLIENTS {
                let b = after[&c];
                prop_assert!(
                    b.held >= Decimal::ZERO,
                    "step {}: client {} held {}",
                    step,
                    c,
                    b.held
                );
                let want = expected_total.get(&c).copied().unwrap_or_default();
                prop_assert_eq!(b.total(), want, "step {}: client {} total", step, c);
                if let Some(f) = frozen.get(&c) {
                    prop_assert_eq!(&b, f, "step {}: locked client {} changed", step, c);
                } else if b.locked {
                    frozen.insert(c, b);
                }
            }
        }
    }

    /// Disputing any one deposit and resolving it leaves the account as it was.
    #[proptest]
    fn dispute_then_resolve_is_identity(
        #[strategy(vec(amount(), 1..30))] amounts: Vec<Decimal>,
        #[strategy(0..#amounts.len())] pick: usize,
    ) {
        let mut p = EventProcessor::new();
        for (i, a) in amounts.iter().enumerate() {
            p.process(entry(1, i as TxId, *a, EntryType::Deposit))
                .unwrap();
        }
        let before = balance(&p, 1);
        p.process(dispute(1, pick as TxId)).unwrap();
        let during = balance(&p, 1);
        prop_assert_eq!(during.held, amounts[pick]);
        prop_assert_eq!(during.total(), before.total());
        p.process(resolve(1, pick as TxId)).unwrap();
        prop_assert_eq!(balance(&p, 1), before);
    }

    /// A chargeback removes exactly the disputed amount and locks the account.
    #[proptest]
    fn chargeback_removes_exactly_the_disputed_amount(
        #[strategy(vec(amount(), 1..30))] amounts: Vec<Decimal>,
        #[strategy(0..#amounts.len())] pick: usize,
    ) {
        let mut p = EventProcessor::new();
        for (i, a) in amounts.iter().enumerate() {
            p.process(entry(1, i as TxId, *a, EntryType::Deposit))
                .unwrap();
        }
        let before = balance(&p, 1);
        p.process(dispute(1, pick as TxId)).unwrap();
        p.process(chargeback(1, pick as TxId)).unwrap();
        let after = balance(&p, 1);
        prop_assert!(after.locked);
        prop_assert_eq!(after.held, Decimal::ZERO);
        prop_assert_eq!(after.available, before.available - amounts[pick]);
    }
}
