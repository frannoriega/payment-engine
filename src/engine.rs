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
//!
//! Events reach workers in batches: the router collects each shard's events
//! in a buffer and sends the whole `Vec` once it holds a full batch
//! (or at [`ShardedEngine::finish`]), so channel overhead is paid per batch,
//! not per event. A batch keeps its events in input order, and so does the
//! channel, so per-client order is unchanged.
//!
//! A partial batch must not wait forever on a slow live source, so
//! [`ShardedEngine::run`] also sends partial batches once the oldest unsent
//! event has waited [`EngineConfig::flush_after`]. The timer is only set up
//! while the source has nothing ready, so a busy source never pays for it.

use std::{
    collections::{HashMap, hash_map::Entry as Slot},
    pin::{Pin, pin},
    task::Poll,
    time::Duration,
};

use anyhow::anyhow;
use metrics::Gauge;
use tokio::{sync::mpsc, task::JoinHandle, time::Instant};
use tracing::{debug, trace, warn};

use crate::{
    event::Event,
    processor::{EventProcessor, Rejection},
    source::{SourceError, TxSource},
    telemetry::{self, Flush, FlushMetrics, Stage, Tally, WorkerMetrics},
    types::{ClientId, TxId},
};

/// Tuning for [`ShardedEngine`]. None of it changes the results, only speed
/// and latency.
#[derive(Clone, Copy, Debug)]
pub struct EngineConfig {
    /// Worker threads (at least one); clients are sharded across them.
    pub workers: usize,
    /// Events per batch sent to a worker (at least one).
    pub batch_size: usize,
    /// Longest an event may wait in a partial batch while the source is idle.
    pub flush_after: Duration,
}

impl Default for EngineConfig {
    fn default() -> Self {
        EngineConfig {
            workers: crate::threads::default_split().0,
            batch_size: 1024,
            flush_after: Duration::from_millis(10),
        }
    }
}

/// Batches queued per worker before the router waits for that worker to
/// catch up (backpressure, so a fast source can't fill memory).
const CHANNEL_CAPACITY: usize = 16;

/// The router's side of one worker.
struct Shard {
    /// Bounded queue of batches to the worker.
    queue: mpsc::Sender<Vec<Event>>,
    /// Events routed to this shard but not yet sent.
    pending: Vec<Event>,
    /// Batches waiting in `queue`, updated on every send.
    queue_depth: Gauge,
}

impl Shard {
    /// Sends the pending events as one batch, if there are any. Waits if
    /// the worker's queue is full.
    async fn flush(
        &mut self,
        batch_size: usize,
        trigger: Flush,
        flushes: &FlushMetrics,
    ) -> anyhow::Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let batch = std::mem::replace(&mut self.pending, Vec::with_capacity(batch_size));
        self.queue
            .send(batch)
            .await
            .map_err(|_| anyhow!("worker stopped unexpectedly"))?;
        flushes.record(trigger);
        self.queue_depth
            .set((self.queue.max_capacity() - self.queue.capacity()) as f64);
        Ok(())
    }
}

/// Routes events to per-client worker threads and collects their final
/// state (see the module docs).
///
/// Lifecycle: [`new`](Self::new) spawns the workers, [`run`](Self::run)
/// feeds them a source (it can be called more than once), and
/// [`finish`](Self::finish) drains them and returns their processors.
pub struct ShardedEngine {
    /// One per worker; shard `i` gets the clients with `client % len == i`.
    shards: Vec<Shard>,
    /// From [`EngineConfig::batch_size`], at least one.
    batch_size: usize,
    /// From [`EngineConfig::flush_after`].
    flush_after: Duration,
    /// When the oldest event still sitting in a partial batch arrived.
    /// Cleared only when every batch is flushed, so after a full batch
    /// goes out it may be older than the oldest event left. That can only
    /// make a timed flush come early, never late.
    oldest_pending: Option<Instant>,
    /// Worker threads, in shard order; each returns its processor when its
    /// queue closes.
    workers: Vec<JoinHandle<EventProcessor>>,
    /// Which client first used each entry id (see module docs).
    owners: HashMap<TxId, ClientId>,
    /// Counts batches sent, by trigger.
    flushes: FlushMetrics,
    /// Events processed by all workers; lets tests see batches arrive.
    #[cfg(test)]
    processed: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl ShardedEngine {
    /// Spawns the worker threads. Must be called within a Tokio runtime.
    pub fn new(config: EngineConfig) -> Self {
        let batch_size = config.batch_size.max(1);
        #[cfg(test)]
        let processed = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (shards, workers) = (0..config.workers.max(1))
            .map(|index| {
                let (queue, mut rx) = mpsc::channel::<Vec<Event>>(CHANNEL_CAPACITY);
                #[cfg(test)]
                let processed = processed.clone();
                // Processing is synchronous, CPU-bound work: run it on a
                // blocking thread, not on the async executor.
                let worker = tokio::task::spawn_blocking(move || {
                    // Every log line from this thread carries `worker=index`.
                    let _span = tracing::info_span!("worker", worker = index).entered();
                    let metrics = WorkerMetrics::new(index);
                    let mut processor = EventProcessor::new();
                    while let Some(batch) = rx.blocking_recv() {
                        #[cfg(test)]
                        let count = batch.len();
                        let mut tally = Tally::default();
                        for event in batch {
                            let (kind, tx, client) = (event.kind(), event.id(), event.client());
                            match processor.process(event) {
                                Ok(()) => {
                                    tally.applied(kind);
                                    trace!(tx, client, kind = kind.as_str(), "applied");
                                }
                                Err(reason) => {
                                    tally.rejected(kind);
                                    telemetry::record_rejection(kind, reason, Stage::Worker);
                                    warn!(
                                        tx,
                                        client,
                                        kind = kind.as_str(),
                                        %reason,
                                        "skipping rejected transaction"
                                    );
                                }
                            }
                        }
                        metrics.record(&tally, &processor);
                        #[cfg(test)]
                        processed.fetch_add(count, std::sync::atomic::Ordering::Relaxed);
                    }
                    debug!(
                        accounts = processor.account_count(),
                        tracked_txs = processor.entry_count(),
                        "worker done"
                    );
                    processor
                });
                (
                    Shard {
                        queue,
                        pending: Vec::with_capacity(batch_size),
                        queue_depth: telemetry::queue_gauge(index),
                    },
                    worker,
                )
            })
            .unzip();
        ShardedEngine {
            shards,
            batch_size,
            flush_after: config.flush_after,
            oldest_pending: None,
            workers,
            owners: HashMap::new(),
            flushes: FlushMetrics::new(),
            #[cfg(test)]
            processed,
        }
    }

    /// Feeds every transaction from `source` to the workers. A malformed
    /// record or a rejected transaction doesn't stop the run: it's logged as
    /// a warning (on stderr; stdout is reserved for the accounts output).
    ///
    /// Fails if the source reports a [`SourceError::Fatal`] (the input is
    /// incomplete, so no result built from it can be trusted) or a worker
    /// stops.
    pub async fn run(&mut self, mut source: impl TxSource) -> anyhow::Result<()> {
        loop {
            let Some(tx) = self.next_or_flush(pin!(source.next())).await? else {
                return Ok(());
            };
            let event = match tx {
                Ok(tx) => Event::from(tx),
                Err(SourceError::Malformed(e)) => {
                    telemetry::record_malformed();
                    warn!(reason = format!("{e:#}"), "skipping malformed record");
                    continue;
                }
                Err(SourceError::Fatal(e)) => return Err(e.context("input failed")),
            };
            match self.route(&event) {
                Ok(shard) => self.push(shard, event).await?,
                Err(reason) => {
                    let kind = event.kind();
                    telemetry::record_rejection(kind, reason, Stage::Router);
                    warn!(
                        tx = event.id(),
                        client = event.client(),
                        kind = kind.as_str(),
                        %reason,
                        "skipping rejected transaction"
                    );
                }
            }
        }
    }

    /// Waits for `next`, sending the partial batches whenever the oldest
    /// unsent event has waited `flush_after` in the meantime. `next` is
    /// polled to completion, never dropped, so it needn't be cancel-safe.
    async fn next_or_flush<T>(
        &mut self,
        mut next: Pin<&mut impl Future<Output = T>>,
    ) -> anyhow::Result<T> {
        // Fast path: the source already has the next transaction, so no
        // timer is created.
        if let Poll::Ready(value) =
            std::future::poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx))).await
        {
            return Ok(value);
        }
        while let Some(since) = self.oldest_pending {
            tokio::select! {
                biased;
                value = next.as_mut() => return Ok(value),
                _ = tokio::time::sleep_until(since + self.flush_after) => {
                    debug!("source idle, sending partial batches");
                    self.flush_all(Flush::Idle).await?
                }
            }
        }
        Ok(next.await)
    }

    /// Routes `event` to its client's worker, sending that worker's batch if
    /// it's full. Fails if the id was already used by another client, or if
    /// the worker stopped. The worker reports its own rejections. Only tests
    /// need it; [`Self::run`] routes and pushes separately so it can tell a
    /// rejection from a stopped worker.
    #[cfg(test)]
    pub async fn dispatch(&mut self, event: Event) -> anyhow::Result<()> {
        let shard = self.route(&event)?;
        self.push(shard, event).await
    }

    /// Picks the shard for `event`, applying the cross-client id rule.
    fn route(&mut self, event: &Event) -> Result<usize, Rejection> {
        let client = match event {
            Event::Entry(entry) => {
                match self.owners.entry(entry.id) {
                    Slot::Occupied(owner) if *owner.get() != entry.client => {
                        return Err(Rejection::DuplicateId);
                    }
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
                    return Err(Rejection::ForeignTx { owner });
                }
                dispute.client
            }
        };
        Ok(client as usize % self.shards.len())
    }

    /// Adds `event` to its shard's batch, sending the batch once it's full.
    async fn push(&mut self, shard: usize, event: Event) -> anyhow::Result<()> {
        self.oldest_pending.get_or_insert_with(Instant::now);
        let shard = &mut self.shards[shard];
        shard.pending.push(event);
        if shard.pending.len() >= self.batch_size {
            shard
                .flush(self.batch_size, Flush::Full, &self.flushes)
                .await?;
        }
        Ok(())
    }

    /// Sends every partial batch.
    async fn flush_all(&mut self, trigger: Flush) -> anyhow::Result<()> {
        for shard in &mut self.shards {
            shard.flush(self.batch_size, trigger, &self.flushes).await?;
        }
        self.oldest_pending = None;
        Ok(())
    }

    /// Sends the partial batches, closes the queues, waits for every worker to
    /// drain its queue, and returns their processors. Clients are split across
    /// them, so no client appears in more than one.
    pub async fn finish(mut self) -> anyhow::Result<Vec<EventProcessor>> {
        self.flush_all(Flush::Finish).await?;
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
        source::{CsvOptions, CsvSource},
        transaction::{Tx, TxType},
        types::{Dispute, DisputeType, Entry, EntryType},
    };

    fn config(workers: usize, batch_size: usize) -> EngineConfig {
        EngineConfig {
            workers,
            batch_size,
            ..EngineConfig::default()
        }
    }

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

    async fn run_sharded(events: Vec<Event>, workers: usize, batch_size: usize) -> Balances {
        let mut engine = ShardedEngine::new(config(workers, batch_size));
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

    /// Sharding and batching never change the outcome: for any stream, worker
    /// count and batch size, final balances equal those of a single
    /// sequential processor. Batches are kept small so most streams span
    /// many of them.
    #[proptest(cases = 256)]
    fn sharded_matches_sequential(
        #[strategy(vec(event(), 1..300))] events: Vec<Event>,
        #[strategy(1usize..6)] workers: usize,
        #[strategy(1usize..20)] batch_size: usize,
    ) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let sharded = rt.block_on(run_sharded(events.clone(), workers, batch_size));
        prop_assert_eq!(sharded, run_sequential(events));
    }

    #[tokio::test]
    async fn cross_client_id_reuse_is_rejected_by_the_router() {
        let mut engine = ShardedEngine::new(config(4, 1));
        let dep = |client, id| {
            Event::Entry(Entry {
                id,
                client,
                amount: Decimal::ONE,
                entry_type: EntryType::Deposit,
            })
        };
        engine.dispatch(dep(1, 7)).await.unwrap();
        assert!(engine.dispatch(dep(2, 7)).await.is_err());
        // Same-client reuse passes the router; the shard rejects it.
        engine.dispatch(dep(1, 7)).await.unwrap();
        let b = balances(&engine.finish().await.unwrap());
        assert_eq!(b[&1], (Decimal::ONE, Decimal::ZERO, false));
        assert!(!b.contains_key(&2));
    }

    /// Regression: an overflowing deposit used to panic its worker, which
    /// failed the whole run and lost every client's output. Now it's one
    /// rejected event, and every shard still finishes.
    #[tokio::test]
    async fn overflowing_deposit_does_not_take_down_the_run() {
        let mut engine = ShardedEngine::new(config(2, 1));
        let dep = |client, id, amount| {
            Event::Entry(Entry {
                id,
                client,
                amount,
                entry_type: EntryType::Deposit,
            })
        };
        for e in [
            dep(1, 1, Decimal::MAX),
            dep(2, 2, Decimal::ONE),
            dep(1, 3, Decimal::ONE),
            dep(2, 4, Decimal::ONE),
        ] {
            engine.dispatch(e).await.unwrap();
        }
        let b = balances(&engine.finish().await.unwrap());
        assert_eq!(b[&1], (Decimal::MAX, Decimal::ZERO, false));
        assert_eq!(b[&2], (Decimal::TWO, Decimal::ZERO, false));
    }

    /// The sample file gives the same balances at every worker count and
    /// batch size.
    #[tokio::test(flavor = "multi_thread")]
    async fn sample_csv_is_identical_across_worker_counts() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("samples/transactions.csv");
        let mut source = CsvSource::from_path(&path, CsvOptions::default())
            .await
            .unwrap();
        let mut events = Vec::new();
        while let Some(tx) = source.next().await {
            events.push(Event::from(tx.unwrap()));
        }
        let reference = run_sequential(events.clone());
        for workers in [1, 2, 3, 8] {
            for batch_size in [1, 7, EngineConfig::default().batch_size] {
                let sharded = run_sharded(events.clone(), workers, batch_size).await;
                assert_eq!(
                    sharded, reference,
                    "{workers} workers, batches of {batch_size}"
                );
            }
        }
    }

    /// A source fed by the test, which can go quiet like a live stream.
    struct ChannelSource(mpsc::UnboundedReceiver<Result<Tx, SourceError>>);

    impl TxSource for ChannelSource {
        async fn next(&mut self) -> Option<Result<Tx, SourceError>> {
            self.0.recv().await
        }
    }

    /// Events in a partial batch reach the workers while the source is still
    /// open but quiet, instead of waiting for the batch to fill.
    #[tokio::test(flavor = "multi_thread")]
    async fn partial_batches_are_flushed_when_the_source_goes_quiet() {
        use std::sync::atomic::Ordering;

        let (feed, rx) = mpsc::unbounded_channel();
        let mut engine = ShardedEngine::new(EngineConfig {
            workers: 2,
            batch_size: 1024,
            flush_after: Duration::from_millis(20),
        });
        let processed = engine.processed.clone();
        let running = tokio::spawn(async move {
            engine.run(ChannelSource(rx)).await.unwrap();
            engine
        });

        for id in 0..3 {
            feed.send(Ok(Tx::new(
                id,
                id as ClientId,
                TxType::Deposit {
                    amount: Decimal::ONE,
                },
            )))
            .unwrap();
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while processed.load(Ordering::Relaxed) < 3 {
            assert!(
                std::time::Instant::now() < deadline,
                "partial batches were never flushed"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // The source is still open; more events still go through.
        feed.send(Ok(Tx::new(
            3,
            0,
            TxType::Deposit {
                amount: Decimal::ONE,
            },
        )))
        .unwrap();
        drop(feed);
        let b = balances(&running.await.unwrap().finish().await.unwrap());
        assert_eq!(b[&0], (Decimal::TWO, Decimal::ZERO, false));
        assert_eq!(b[&2], (Decimal::ONE, Decimal::ZERO, false));
    }

    fn deposit(id: TxId, client: ClientId) -> Result<Tx, SourceError> {
        Ok(Tx::new(
            id,
            client,
            TxType::Deposit {
                amount: Decimal::ONE,
            },
        ))
    }

    /// A malformed record is skipped and the run carries on.
    #[tokio::test]
    async fn malformed_records_are_skipped() {
        let (feed, rx) = mpsc::unbounded_channel();
        feed.send(deposit(1, 1)).unwrap();
        feed.send(Err(SourceError::Malformed(anyhow!("line 3: bad"))))
            .unwrap();
        feed.send(deposit(2, 1)).unwrap();
        drop(feed);
        let mut engine = ShardedEngine::new(config(2, 1));
        engine.run(ChannelSource(rx)).await.unwrap();
        let b = balances(&engine.finish().await.unwrap());
        assert_eq!(b[&1], (Decimal::TWO, Decimal::ZERO, false));
    }

    /// A fatal source error stops the run with an error, even though the
    /// source still had transactions after it.
    #[tokio::test]
    async fn fatal_source_errors_stop_the_run() {
        let (feed, rx) = mpsc::unbounded_channel();
        feed.send(deposit(1, 1)).unwrap();
        feed.send(Err(SourceError::Fatal(anyhow!("disk on fire"))))
            .unwrap();
        feed.send(deposit(2, 1)).unwrap();
        drop(feed);
        let mut engine = ShardedEngine::new(config(2, 1));
        let err = engine.run(ChannelSource(rx)).await.unwrap_err();
        assert!(format!("{err:#}").contains("disk on fire"), "{err:#}");
    }
}
