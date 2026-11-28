use std::sync::Arc;

use anyhow::anyhow;
use dashmap::{DashMap, mapref::entry::Entry as Slot};

use crate::{
    account::Account,
    event::Event,
    types::{ClientId, DisputeType, Entry, EntryType, TxId},
};

#[derive(PartialEq)]
enum DisputedState {
    Undisputed,
    Disputed,
    Resolved,
    Chargedback,
    /// A withdrawal refused for insufficient funds. It's kept only so its id
    /// stays used up; it moved no money and can't be disputed.
    Rejected,
}

struct EntryState {
    entry: Entry,
    disputed: DisputedState,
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
                // Lock order is always `entries` then `accounts` (disputes do
                // the same), so two events can't deadlock each other. Holding
                // the vacant slot also reserves the id: a concurrent event with
                // the same id can't get in between this check and the insert.
                let slot = match self.entries.entry(id) {
                    Slot::Occupied(_) => {
                        return Err(anyhow!("Transaction already exists with id {}", id));
                    }
                    Slot::Vacant(slot) => slot,
                };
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
                    EntryType::Withdrawal => {
                        if entry.amount > account.available {
                            // Record it anyway so its id is used up.
                            slot.insert(EntryState {
                                entry,
                                disputed: DisputedState::Rejected,
                            });
                            return Err(anyhow!("Cannot withdraw more funds than those available"));
                        }
                        account.available -= entry.amount
                    }
                }
                slot.insert(EntryState {
                    entry,
                    disputed: DisputedState::Undisputed,
                });
            }
            Event::Dispute(dispute) => {
                let id = dispute.id;
                let client = dispute.client;
                let mut entry_state = self
                    .entries
                    .get_mut(&id)
                    .ok_or_else(|| anyhow!("Entry {} does not exist", id))?;
                let disputed_entry_client = entry_state.entry.client;
                if disputed_entry_client != client {
                    return Err(anyhow!(
                        "Client {} cannot dispute client's {} entry",
                        client,
                        disputed_entry_client
                    ));
                }
                if entry_state.disputed == DisputedState::Rejected {
                    return Err(anyhow!("Transaction {} was rejected and cannot be disputed", id));
                }
                // `entries` is locked above, `accounts` second: same order as
                // the entry path.
                let mut account = self
                    .accounts
                    .entry(client)
                    .or_insert_with(|| Account::empty(client));
                if account.locked {
                    return Err(anyhow!("Cannot dispute transaction on a locked account"));
                }
                let amount = entry_state.entry.amount;
                let disputed = &entry_state.disputed;
                match dispute.dispute_type {
                    DisputeType::Dispute => {
                        if !matches!(disputed, DisputedState::Undisputed) {
                            return Err(anyhow!("Transaction {} was already disputed", id));
                        }
                        entry_state.disputed = DisputedState::Disputed;
                        account.available -= amount;
                        account.held += amount;
                    }
                    DisputeType::Resolve => {
                        if !matches!(disputed, DisputedState::Disputed) {
                            return Err(anyhow!("Cannot resolve undisputed transaction {}", id));
                        }
                        entry_state.disputed = DisputedState::Resolved;
                        account.available += amount;
                        account.held -= amount;
                    }
                    DisputeType::Chargeback => {
                        if !matches!(disputed, DisputedState::Disputed) {
                            return Err(anyhow!("Cannot chargeback undisputed transaction {}", id));
                        }
                        entry_state.disputed = DisputedState::Chargedback;
                        account.held -= amount;
                        account.locked = true
                    }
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
    //! Three layers:
    //! - unit tests, one per edge case, so a failure names the broken rule;
    //! - property tests (`#[proptest]` from `test-strategy`) that run random
    //!   streams of operations, with ids and clients drawn from small pools so
    //!   duplicates, cross-client disputes and post-chargeback activity come up
    //!   all the time;
    //! - an end-to-end run of `samples/transactions.csv` against its expected
    //!   balances.
    //!
    //! Rules assumed (from the journal): a rejected transaction leaves state
    //! untouched; a dispute may push `available` below zero; anything touching a
    //! locked account is rejected; a transaction that was resolved or charged back
    //! can't be disputed again.

    use std::{
        collections::{BTreeMap, BTreeSet, HashMap},
        ops::Range,
        path::Path,
    };

    use proptest::{collection::vec, prelude::*};
    use rust_decimal::Decimal;
    use test_strategy::{Arbitrary, proptest};

    use super::EventProcessor;
    use crate::{
        event::Event,
        source::{CsvSource, TxSource},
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
        Balance { available: d(available), held: d(held), locked }
    }

    /// Balance of `client`; a client the processor never saw counts as empty.
    fn balance(p: &EventProcessor, client: ClientId) -> Balance {
        p.accounts
            .get(&client)
            .map(|a| Balance { available: a.available, held: a.held, locked: a.locked })
            .unwrap_or_default()
    }

    fn entry(client: ClientId, id: TxId, amount: Decimal, entry_type: EntryType) -> Event {
        Event::Entry(Entry { id, client, amount, entry_type })
    }

    fn dep(client: ClientId, id: TxId, amount: &str) -> Event {
        entry(client, id, d(amount), EntryType::Deposit)
    }

    fn wd(client: ClientId, id: TxId, amount: &str) -> Event {
        entry(client, id, d(amount), EntryType::Withdrawal)
    }

    fn claim(client: ClientId, id: TxId, dispute_type: DisputeType) -> Event {
        Event::Dispute(Dispute { id, client, dispute_type })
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
    fn accept_all(p: &EventProcessor, events: impl IntoIterator<Item = Event>) {
        for (i, e) in events.into_iter().enumerate() {
            if let Err(err) = p.process(e) {
                panic!("setup event #{i} was rejected: {err:#}");
            }
        }
    }

    fn rejects(p: &EventProcessor, e: Event) {
        assert!(p.process(e).is_err(), "event was accepted but should be rejected");
    }

    // ---------------------------------------------------------------------------
    // 1. Repeated transaction ids
    // ---------------------------------------------------------------------------

    #[test]
    fn repeated_deposit_id_for_same_client_is_rejected() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10")]);
        rejects(&p, dep(1, 1, "5"));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    #[test]
    fn repeated_id_from_another_client_is_rejected() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10")]);
        rejects(&p, dep(2, 1, "5"));
        rejects(&p, wd(2, 1, "1"));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
        assert_eq!(balance(&p, 2), Balance::default());
    }

    #[test]
    fn withdrawal_reusing_a_deposit_id_is_rejected() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10")]);
        rejects(&p, wd(1, 1, "3"));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    #[test]
    fn dispute_carries_the_id_of_an_existing_tx_and_is_not_a_duplicate() {
        // Dispute/resolve/chargeback point *at* an existing id; they must not be
        // mistaken for a repeated id.
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), dispute(1, 1)]);
        assert_eq!(balance(&p, 1), bal("0", "10", false));
    }

    #[test]
    fn rejected_withdrawal_consumes_its_id() {
        // A withdrawal refused for insufficient funds still uses up its id, and
        // can't be disputed since it never moved any money.
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "5")]);
        rejects(&p, wd(1, 2, "10"));
        rejects(&p, dispute(1, 2));
        rejects(&p, dep(1, 2, "1"));
        rejects(&p, dep(2, 2, "1"));
        assert_eq!(balance(&p, 1), bal("5", "0", false));
        assert_eq!(balance(&p, 2), Balance::default());
    }

    // ---------------------------------------------------------------------------
    // 2. Disputing a transaction that's already disputed
    // ---------------------------------------------------------------------------

    #[test]
    fn disputing_an_already_disputed_tx_is_rejected() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), dispute(1, 1)]);
        rejects(&p, dispute(1, 1));
        // Held once, not twice.
        assert_eq!(balance(&p, 1), bal("0", "10", false));
    }

    // ---------------------------------------------------------------------------
    // 3. Dispute/resolve/chargeback after the tx was resolved or charged back
    // ---------------------------------------------------------------------------

    #[test]
    fn any_claim_on_a_resolved_tx_is_rejected() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), dispute(1, 1), resolve(1, 1)]);
        rejects(&p, resolve(1, 1));
        rejects(&p, chargeback(1, 1));
        rejects(&p, dispute(1, 1));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    #[test]
    fn any_claim_on_a_charged_back_tx_is_rejected() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), dep(1, 2, "5"), dispute(1, 1), chargeback(1, 1)]);
        let after = bal("5", "0", true);
        assert_eq!(balance(&p, 1), after);
        rejects(&p, dispute(1, 1));
        rejects(&p, resolve(1, 1));
        rejects(&p, chargeback(1, 1));
        assert_eq!(balance(&p, 1), after);
    }

    // ---------------------------------------------------------------------------
    // 4. Activity for a client after a chargeback (locked account)
    // ---------------------------------------------------------------------------

    #[test]
    fn locked_account_rejects_new_entries() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), dep(1, 2, "5"), dispute(1, 1), chargeback(1, 1)]);
        rejects(&p, dep(1, 3, "100"));
        rejects(&p, wd(1, 4, "1"));
        assert_eq!(balance(&p, 1), bal("5", "0", true));
    }

    #[test]
    fn locked_account_rejects_new_disputes() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), dep(1, 2, "5"), dispute(1, 1), chargeback(1, 1)]);
        rejects(&p, dispute(1, 2));
        assert_eq!(balance(&p, 1), bal("5", "0", true));
    }

    #[test]
    fn funds_still_held_when_account_locks_cannot_be_released() {
        // Current behaviour: tx 2 is mid-dispute when tx 1's chargeback locks the
        // account, so its 5 stay in `held` for good. Worth a product decision.
        let p = EventProcessor::new();
        accept_all(&p, [
            dep(1, 1, "10"),
            dep(1, 2, "5"),
            dispute(1, 1),
            dispute(1, 2),
            chargeback(1, 1),
        ]);
        rejects(&p, resolve(1, 2));
        rejects(&p, chargeback(1, 2));
        assert_eq!(balance(&p, 1), bal("0", "5", true));
    }

    #[test]
    fn id_rejected_on_a_locked_account_stays_free_for_others() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), dispute(1, 1), chargeback(1, 1)]);
        rejects(&p, dep(1, 99, "1"));
        accept_all(&p, [dep(2, 99, "1")]);
        assert_eq!(balance(&p, 2), bal("1", "0", false));
    }

    #[test]
    fn locking_one_account_does_not_affect_others() {
        let p = EventProcessor::new();
        accept_all(&p, [
            dep(1, 1, "10"),
            dep(2, 2, "7"),
            dispute(1, 1),
            chargeback(1, 1),
            dep(2, 3, "3"),
            wd(2, 4, "2"),
        ]);
        assert_eq!(balance(&p, 2), bal("8", "0", false));
    }

    // ---------------------------------------------------------------------------
    // 5. A client disputing another client's transaction
    // ---------------------------------------------------------------------------

    #[test]
    fn client_cannot_dispute_another_clients_tx() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), dep(2, 2, "4")]);
        rejects(&p, dispute(2, 1));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
        assert_eq!(balance(&p, 2), bal("4", "0", false));
    }

    #[test]
    fn client_cannot_resolve_or_chargeback_another_clients_dispute() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), dispute(1, 1)]);
        rejects(&p, resolve(2, 1));
        rejects(&p, chargeback(2, 1));
        assert_eq!(balance(&p, 1), bal("0", "10", false));
        assert_eq!(balance(&p, 2), Balance::default());
        // The rightful owner can still settle it.
        accept_all(&p, [resolve(1, 1)]);
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    // ---------------------------------------------------------------------------
    // 6. Withdrawing more than available
    // ---------------------------------------------------------------------------

    #[test]
    fn withdrawal_over_available_is_rejected() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10")]);
        rejects(&p, wd(1, 2, "10.0001"));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    #[test]
    fn withdrawal_of_exactly_available_is_accepted() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), wd(1, 2, "10")]);
        assert_eq!(balance(&p, 1), bal("0", "0", false));
    }

    #[test]
    fn withdrawal_from_unknown_client_is_rejected() {
        let p = EventProcessor::new();
        rejects(&p, wd(1, 1, "1"));
        assert_eq!(balance(&p, 1), Balance::default());
    }

    #[test]
    fn held_funds_cannot_be_withdrawn() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), dep(1, 2, "3"), dispute(1, 1)]);
        rejects(&p, wd(1, 3, "4"));
        accept_all(&p, [wd(1, 4, "3")]);
        assert_eq!(balance(&p, 1), bal("0", "10", false));
    }

    // ---------------------------------------------------------------------------
    // Extra edge cases
    // ---------------------------------------------------------------------------

    #[test]
    fn claims_on_unknown_tx_are_rejected() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10")]);
        rejects(&p, dispute(1, 42));
        rejects(&p, resolve(1, 42));
        rejects(&p, chargeback(1, 42));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    #[test]
    fn resolve_or_chargeback_without_dispute_is_rejected() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10")]);
        rejects(&p, resolve(1, 1));
        rejects(&p, chargeback(1, 1));
        assert_eq!(balance(&p, 1), bal("10", "0", false));
    }

    #[test]
    fn dispute_can_push_available_negative() {
        // Journal: if the funds were already spent, available goes negative.
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), wd(1, 2, "8"), dispute(1, 1)]);
        assert_eq!(balance(&p, 1), bal("-8", "10", false));
        // And a chargeback leaves the client in debt.
        accept_all(&p, [chargeback(1, 1)]);
        assert_eq!(balance(&p, 1), bal("-8", "0", true));
    }

    #[test]
    fn disputing_a_withdrawal_holds_its_amount() {
        // Current behaviour: same arithmetic as a deposit (available -= amount,
        // held += amount). Arguably a disputed withdrawal should *credit* the
        // client instead. This test pins today's behaviour; revisit if that changes.
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), wd(1, 2, "4"), dispute(1, 2)]);
        assert_eq!(balance(&p, 1), bal("2", "4", false));
    }

    #[test]
    fn resolve_restores_the_pre_dispute_balance() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "10"), dep(1, 2, "2.5")]);
        let before = balance(&p, 1);
        accept_all(&p, [dispute(1, 1), resolve(1, 1)]);
        assert_eq!(balance(&p, 1), before);
    }

    #[test]
    fn four_decimal_precision_is_exact() {
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "0.1"), dep(1, 2, "0.2"), dep(1, 3, "0.0001")]);
        assert_eq!(balance(&p, 1).available, d("0.3001"));
        accept_all(&p, [wd(1, 4, "0.3001")]);
        assert_eq!(balance(&p, 1).available, Decimal::ZERO);
    }

    #[test]
    fn zero_amount_deposit_is_accepted() {
        // Current behaviour; pins it so a change is a deliberate one.
        let p = EventProcessor::new();
        accept_all(&p, [dep(1, 1, "0")]);
        assert_eq!(balance(&p, 1), Balance::default());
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
                Op::Deposit { client, tx, amount } => entry(*client, *tx, *amount, EntryType::Deposit),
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
        Rejected, // withdrawal refused for funds: id used up, not disputable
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
                    if acc.locked {
                        return false;
                    }
                    match e.entry_type {
                        EntryType::Deposit => acc.available += e.amount,
                        EntryType::Withdrawal if e.amount > acc.available => {
                            self.txs.insert(e.id, ModelTx { client: e.client, amount: e.amount, state: State::Rejected });
                            return false;
                        }
                        EntryType::Withdrawal => acc.available -= e.amount,
                    }
                    self.txs.insert(e.id, ModelTx { client: e.client, amount: e.amount, state: State::Ok });
                    true
                }
                Event::Dispute(c) => {
                    let Some(tx) = self.txs.get_mut(&c.id) else { return false };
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
        let p = EventProcessor::new();
        let mut model = Model::default();
        for (step, op) in ops.iter().enumerate() {
            // `Event` isn't `Clone`: build it twice, both before the model mutates.
            let for_model = op.to_event(|tx| model.owner(tx));
            let for_processor = op.to_event(|tx| model.owner(tx));
            let expected = model.apply(&for_model);
            let actual = p.process(for_processor);
            prop_assert_eq!(actual.is_ok(), expected, "step {}: {:?} -> {:?}", step, op, actual.err());
            for c in CLIENTS {
                let want = model.accounts.get(&c).copied().unwrap_or_default();
                prop_assert_eq!(balance(&p, c), want, "step {}: client {} after {:?}", step, c, op);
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
        let p = EventProcessor::new();
        // Accepted entries: tx -> (client, signed amount).
        let mut ledger: HashMap<TxId, (ClientId, Decimal)> = HashMap::new();
        let mut expected_total: BTreeMap<ClientId, Decimal> = BTreeMap::new();
        let mut frozen: BTreeMap<ClientId, Balance> = BTreeMap::new();

        for (step, op) in ops.iter().enumerate() {
            let event = op.to_event(|tx| ledger.get(&tx).map(|(c, _)| *c));
            let before = snapshot(&p);
            // Capture what we need before `event` is moved into the processor.
            let (client, id, kind) = match &event {
                Event::Entry(e) => (e.client, e.id, Some((e.amount, matches!(e.entry_type, EntryType::Deposit)))),
                Event::Dispute(c) => (c.client, c.id, None),
            };
            let is_chargeback = matches!(&event, Event::Dispute(c) if matches!(c.dispute_type, DisputeType::Chargeback));
            let accepted = p.process(event).is_ok();
            let after = snapshot(&p);

            if !accepted {
                prop_assert_eq!(&after, &before, "step {}: rejected {:?} changed state", step, op);
                continue;
            }
            match kind {
                Some((amount, true)) => {
                    ledger.insert(id, (client, amount));
                    *expected_total.entry(client).or_default() += amount;
                }
                Some((amount, false)) => {
                    prop_assert!(amount <= before[&client].available, "step {}: overdraft {:?}", step, op);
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
                prop_assert!(b.held >= Decimal::ZERO, "step {}: client {} held {}", step, c, b.held);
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
        let p = EventProcessor::new();
        for (i, a) in amounts.iter().enumerate() {
            p.process(entry(1, i as TxId, *a, EntryType::Deposit)).unwrap();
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
        let p = EventProcessor::new();
        for (i, a) in amounts.iter().enumerate() {
            p.process(entry(1, i as TxId, *a, EntryType::Deposit)).unwrap();
        }
        let before = balance(&p, 1);
        p.process(dispute(1, pick as TxId)).unwrap();
        p.process(chargeback(1, pick as TxId)).unwrap();
        let after = balance(&p, 1);
        prop_assert!(after.locked);
        prop_assert_eq!(after.held, Decimal::ZERO);
        prop_assert_eq!(after.available, before.available - amounts[pick]);
    }

    // ---------------------------------------------------------------------------
    // Concurrency
    // ---------------------------------------------------------------------------

    /// Several threads hammer the same ids and accounts, mixing deposits with
    /// disputes/resolves so both lock paths (`entries` then `accounts`) run
    /// at once. Each id must be accepted exactly once, money must be conserved,
    /// and the test must finish (a lock-order deadlock would hang it).
    #[test]
    fn concurrent_processing_accepts_each_id_once_without_deadlock() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        const THREADS: u32 = 8;
        const IDS: u32 = 2_000;
        const CLIENTS: u32 = 4;
        let p = EventProcessor::new();
        let accepted = AtomicUsize::new(0);
        std::thread::scope(|s| {
            for t in 0..THREADS {
                let (p, accepted) = (&p, &accepted);
                s.spawn(move || {
                    for i in 0..IDS {
                        // Each thread walks the ids from a different offset.
                        let id = (i + t * IDS / THREADS) % IDS;
                        let client = (id % CLIENTS) as ClientId;
                        if p.process(dep(client, id, "1")).is_ok() {
                            accepted.fetch_add(1, Ordering::Relaxed);
                        }
                        let prev = id.wrapping_sub(CLIENTS) % IDS;
                        let _ = p.process(dispute(client, prev));
                        let _ = p.process(resolve(client, prev));
                    }
                });
            }
        });
        assert_eq!(accepted.load(Ordering::Relaxed), IDS as usize);
        let total: Decimal = (0..CLIENTS).map(|c| balance(&p, c as ClientId).total()).sum();
        assert_eq!(total, Decimal::from(IDS));
    }

    // ---------------------------------------------------------------------------
    // Sample file, end to end
    // ---------------------------------------------------------------------------

    /// Runs `samples/transactions.csv` (1000 rows with all the edge cases above
    /// mixed in) and checks the final balances against
    /// `samples/transactions.expected.csv`.
    #[tokio::test]
    async fn sample_csv_produces_expected_balances() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("samples");
        let mut source = CsvSource::from_path(dir.join("transactions.csv")).await.unwrap();
        let p = EventProcessor::new();
        let mut rows = 0;
        while let Some(tx) = source.next().await {
            rows += 1;
            // Rejections are expected: the file is full of invalid transactions.
            let _ = p.process(Event::from(tx.expect("sample rows are well-formed")));
        }
        assert_eq!(rows, 1000);

        let expected = std::fs::read_to_string(dir.join("transactions.expected.csv")).unwrap();
        let mut seen = BTreeSet::new();
        for line in expected.lines().skip(1).filter(|l| !l.trim().is_empty()) {
            let f: Vec<&str> = line.split(',').map(str::trim).collect();
            let client: ClientId = f[0].parse().unwrap();
            let want = Balance { available: d(f[1]), held: d(f[2]), locked: f[4].parse().unwrap() };
            assert_eq!(want.total(), d(f[3]), "expected file is inconsistent for client {client}");
            assert_eq!(balance(&p, client), want, "client {client}");
            seen.insert(client);
        }
        // Any account not listed must be empty (e.g. only rejected activity).
        for r in p.accounts.iter() {
            if !seen.contains(r.key()) {
                assert_eq!(balance(&p, *r.key()), Balance::default(), "unexpected client {}", r.key());
            }
        }
    }
}
