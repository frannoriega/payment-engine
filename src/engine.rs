//! Parallel event processing, sharded by client.
//!
//! Every rule the processor enforces is scoped to one client's account, so
//! the only ordering that matters is *per client*. [`ShardedEngine`] routes
//! each event to worker `client % N`: a client's events all reach the same
//! worker, in input order, while different clients are processed in parallel.
//!
//! Each worker owns its own [`EventProcessor`], so shards share no state and
//! never contend on locks.
//!
//! The one rule that crosses clients is transaction-id uniqueness: an id used
//! by one client's entry can't be reused by another. If two shards raced on
//! the same id, which one wins would depend on thread timing. So the router,
//! which sees events in input order, records the client that first used each
//! entry id and rejects reuse by any other client before routing. Reuse by the
//! *same* client is still caught by that client's shard, in order.
//!
//! One difference from a single sequential processor: an entry rejected on a
//! locked account still claims its id here, so another client can't take
//! that id later. That only matters for input that already breaks the
//! "ids are globally unique" guarantee.
//!
//! For the same reason, a dispute/resolve/chargeback sent by a client other
//! than the id's owner is rejected by the router: the claimant's shard doesn't
//! hold the entry, so it could only answer "does not exist".

use std::collections::{HashMap, hash_map::Entry as Slot};

use anyhow::{anyhow, bail};
use tokio::{sync::mpsc, task::JoinHandle};

use crate::{
    event::Event,
    processor::EventProcessor,
    source::TxSource,
    types::{ClientId, TxId},
};

/// Events queued per worker before the router waits for that worker to
/// catch up (backpressure, so a fast source can't fill memory).
const CHANNEL_CAPACITY: usize = 1024;

pub struct ShardedEngine {
    shards: Vec<mpsc::Sender<Event>>,
    workers: Vec<JoinHandle<EventProcessor>>,
    /// Which client first used each entry id (see module docs).
    owners: HashMap<TxId, ClientId>,
}

impl ShardedEngine {
    /// Spawns `workers` worker threads (at least one). Must be called within
    /// a Tokio runtime.
    pub fn new(workers: usize) -> Self {
        let (shards, workers) = (0..workers.max(1))
            .map(|_| {
                let (queue, mut rx) = mpsc::channel::<Event>(CHANNEL_CAPACITY);
                // Processing is synchronous, CPU-bound work: run it on a
                // blocking thread, not on the async executor.
                let worker = tokio::task::spawn_blocking(move || {
                    let mut processor = EventProcessor::new();
                    while let Some(event) = rx.blocking_recv() {
                        if let Err(e) = processor.process(event) {
                            eprintln!("skipping transaction: {e:#}");
                        }
                    }
                    processor
                });
                (queue, worker)
            })
            .unzip();
        ShardedEngine { shards, workers, owners: HashMap::new() }
    }

    /// Feeds every transaction from `source` to the workers. A bad record or
    /// a rejected transaction doesn't stop the run: it's reported on stderr
    /// (stdout is reserved for the accounts output). Fails only if a worker
    /// stops.
    pub async fn run(&mut self, mut source: impl TxSource) -> anyhow::Result<()> {
        while let Some(tx) = source.next().await {
            let routed = tx.map(Event::from).and_then(|event| Ok((self.route(&event)?, event)));
            match routed {
                Ok((shard, event)) => self.send(shard, event).await?,
                Err(e) => eprintln!("skipping transaction: {e:#}"),
            }
        }
        Ok(())
    }

    /// Routes `event` to its client's worker. Fails if the id was already
    /// used by another client, or if the worker stopped. The worker reports
    /// its own rejections. Only tests need it; [`Self::run`] routes and sends
    /// separately so it can tell a rejection from a stopped worker.
    #[cfg(test)]
    pub async fn dispatch(&mut self, event: Event) -> anyhow::Result<()> {
        let shard = self.route(&event)?;
        self.send(shard, event).await
    }

    async fn send(&mut self, shard: usize, event: Event) -> anyhow::Result<()> {
        self.shards[shard]
            .send(event)
            .await
            .map_err(|_| anyhow!("worker stopped unexpectedly"))
    }

    /// Picks the shard for `event`, applying the cross-client id rule.
    fn route(&mut self, event: &Event) -> anyhow::Result<usize> {
        let client = match event {
            Event::Entry(entry) => {
                match self.owners.entry(entry.id) {
                    Slot::Occupied(owner) if *owner.get() != entry.client => bail!(
                        "Transaction already exists with id {} (client {})",
                        entry.id,
                        owner.get()
                    ),
                    Slot::Occupied(_) => {}
                    Slot::Vacant(slot) => {
                        slot.insert(entry.client);
                    }
                }
                entry.client
            }
            Event::Dispute(dispute) => {
                // The owner's shard holds the entry, not the claimant's, so
                // reject foreign claims here, with the same error the
                // sequential processor gives.
                if let Some(&owner) = self.owners.get(&dispute.id)
                    && owner != dispute.client
                {
                    bail!("Client {} cannot dispute client's {} entry", dispute.client, owner);
                }
                dispute.client
            }
        };
        Ok(client as usize % self.shards.len())
    }

    /// Closes the queues, waits for every worker to drain its queue, and
    /// returns their processors. Clients are split across them, so no client
    /// appears in more than one.
    pub async fn finish(self) -> anyhow::Result<Vec<EventProcessor>> {
        drop(self.shards);
        let mut processors = Vec::with_capacity(self.workers.len());
        for worker in self.workers {
            processors.push(worker.await?);
        }
        Ok(processors)
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, path::Path};

    use proptest::{collection::vec, prelude::*};
    use rust_decimal::Decimal;
    use test_strategy::proptest;

    use super::*;
    use crate::{
        source::CsvSource,
        types::{Dispute, DisputeType, Entry, EntryType},
    };

    type Balances = BTreeMap<ClientId, (Decimal, Decimal, bool)>;

    fn balances<'a>(processors: impl IntoIterator<Item = &'a EventProcessor>) -> Balances {
        let mut out = Balances::new();
        for p in processors {
            for a in p.accounts() {
                let prev = out.insert(a.client, (a.available, a.held, a.locked));
                assert!(prev.is_none(), "client {} appears in two shards", a.client);
            }
        }
        out
    }

    async fn run_sharded(events: Vec<Event>, workers: usize) -> Balances {
        let mut engine = ShardedEngine::new(workers);
        for e in events {
            let _ = engine.dispatch(e).await;
        }
        balances(&engine.finish().await.unwrap())
    }

    /// Sequential reference: one processor, applying the router's
    /// cross-client id rule.
    fn run_sequential(events: Vec<Event>) -> Balances {
        let mut p = EventProcessor::new();
        let mut owners = HashMap::new();
        for e in events {
            if let Event::Entry(entry) = &e
                && *owners.entry(entry.id).or_insert(entry.client) != entry.client
            {
                continue;
            }
            let _ = p.process(e);
        }
        balances([&p])
    }

    fn event() -> impl Strategy<Value = Event> {
        // Small pools so duplicate ids, cross-client claims and locked
        // accounts come up often.
        let amount = (0i64..=500_000).prop_map(|n| Decimal::new(n, 4));
        let entry_type = prop_oneof![Just(EntryType::Deposit), Just(EntryType::Withdrawal)];
        let dispute_type = prop_oneof![
            Just(DisputeType::Dispute),
            Just(DisputeType::Resolve),
            Just(DisputeType::Chargeback)
        ];
        prop_oneof![
            3 => (0u16..8, 0u32..40, amount, entry_type)
                .prop_map(|(client, id, amount, entry_type)| Event::Entry(Entry { id, client, amount, entry_type })),
            2 => (0u16..8, 0u32..40, dispute_type)
                .prop_map(|(client, id, dispute_type)| Event::Dispute(Dispute { id, client, dispute_type })),
        ]
    }

    /// Sharding never changes the outcome: for any stream and worker count,
    /// final balances equal those of a single sequential processor.
    #[proptest(cases = 256)]
    fn sharded_matches_sequential(
        #[strategy(vec(event(), 1..300))] events: Vec<Event>,
        #[strategy(1usize..6)] workers: usize,
    ) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let sharded = rt.block_on(run_sharded(events.clone(), workers));
        prop_assert_eq!(sharded, run_sequential(events));
    }

    #[tokio::test]
    async fn cross_client_id_reuse_is_rejected_by_the_router() {
        let mut engine = ShardedEngine::new(4);
        let dep = |client, id| Event::Entry(Entry { id, client, amount: Decimal::ONE, entry_type: EntryType::Deposit });
        engine.dispatch(dep(1, 7)).await.unwrap();
        assert!(engine.dispatch(dep(2, 7)).await.is_err());
        // Same-client reuse passes the router; the shard rejects it.
        engine.dispatch(dep(1, 7)).await.unwrap();
        let b = balances(&engine.finish().await.unwrap());
        assert_eq!(b[&1], (Decimal::ONE, Decimal::ZERO, false));
        assert!(!b.contains_key(&2));
    }

    /// The sample file gives the same balances at every worker count.
    #[tokio::test(flavor = "multi_thread")]
    async fn sample_csv_is_identical_across_worker_counts() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("samples/transactions.csv");
        let mut source = CsvSource::from_path(&path).await.unwrap();
        let mut events = Vec::new();
        while let Some(tx) = source.next().await {
            events.push(Event::from(tx.unwrap()));
        }
        let reference = run_sequential(events.clone());
        for workers in [1, 2, 3, 8] {
            let sharded = run_sharded(events.clone(), workers).await;
            assert_eq!(sharded, reference, "{workers} workers");
        }
    }
}
