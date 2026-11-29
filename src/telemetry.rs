//! Logs and metrics.
//!
//! **Logs** go to stderr through `tracing` (stdout carries the accounts
//! CSV). The filter comes from `RUST_LOG` and defaults to `warn`, e.g.
//! `RUST_LOG=debug` or `RUST_LOG=payment_engine=trace`. Levels:
//!
//! - WARN: a skipped transaction (rejected, or a malformed record), with
//!   `tx`, `client`, `kind` and `reason` as fields.
//! - INFO: once-per-run lines (configuration, summary).
//! - DEBUG: per-batch events (timed flushes, worker shutdown).
//! - TRACE: per-event lines on the hot path. A disabled `tracing` callsite
//!   costs one cached check, so these are free unless switched on.
//!
//! **Metrics** go through the `metrics` facade to a Prometheus recorder, which
//! is only installed when asked for (`--metrics-addr` serves `/metrics` over
//! HTTP, `--metrics-dump` prints them to stderr at exit). Without it every
//! metric call is a no-op. Installing it costs a one-time ~200ms at startup
//! (the exporter's `quanta` clock calibrates itself), which is why it's
//! opt-in rather than always on for short batch runs.
//!
//! Hot path: workers don't touch shared counters per event. Each one counts
//! a batch in a plain local [`Tally`] and adds it to pre-registered counter
//! handles once per batch ([`WorkerMetrics::record`]). Rejection reasons are
//! counted as they happen: they're the exception, and already pay for a WARN
//! line.

use std::{
    io::IsTerminal,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use metrics::{Counter, Gauge, Unit, counter, describe_counter, describe_gauge, gauge};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tracing_subscriber::EnvFilter;

use crate::{event::EventKind, processor::EventProcessor, processor::Rejection};

// Metric names. Their labels and meanings are registered in `describe`.

/// Events seen, by family, kind and outcome.
pub const EVENTS: &str = "payment_engine_events_total";
/// Rejected events, by kind, reason and stage.
pub const REJECTIONS: &str = "payment_engine_rejections_total";
/// Input records that couldn't be parsed.
pub const MALFORMED: &str = "payment_engine_malformed_records_total";
/// Events processed, by worker.
pub const WORKER_EVENTS: &str = "payment_engine_worker_events_total";
/// Batches queued for each worker.
pub const WORKER_QUEUE: &str = "payment_engine_worker_queue_batches";
/// Batches sent to workers, by [`Flush`] trigger.
pub const BATCHES_SENT: &str = "payment_engine_batches_sent_total";
/// Accounts held, by worker.
pub const ACCOUNTS: &str = "payment_engine_accounts";
/// Entries kept for disputes, by worker.
pub const TRACKED_TXS: &str = "payment_engine_tracked_transactions";
/// Thread split, by stage.
pub const THREADS_CONFIGURED: &str = "payment_engine_threads_configured";
/// Cores busy on average since the previous sample.
pub const CPU_UTILIZATION: &str = "process_cpu_utilization";

/// How often process gauges (CPU, threads, memory) are sampled.
const SAMPLE_EVERY: Duration = Duration::from_secs(1);

/// Logs to stderr, filtered by `RUST_LOG` (default `warn`).
pub fn init_logging() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .with_env_filter(filter)
        .init();
}

/// The installed metrics recorder, and the process sampler feeding it.
pub struct Metrics {
    /// Renders the recorder's current values.
    handle: PrometheusHandle,
    /// Shared with the periodic sampling task, so `render` can sample too.
    sampler: Arc<Mutex<ProcessSampler>>,
}

impl Metrics {
    /// Installs the global recorder, serves it on `addr` if given, and starts
    /// sampling process gauges. Must be called within a Tokio runtime.
    pub fn install(addr: Option<SocketAddr>) -> anyhow::Result<Self> {
        let handle = match addr {
            Some(addr) => {
                let (recorder, exporter) =
                    PrometheusBuilder::new().with_http_listener(addr).build()?;
                let handle = recorder.handle();
                metrics::set_global_recorder(recorder)?;
                tokio::spawn(async move {
                    if let Err(e) = exporter.await {
                        tracing::error!(error = ?e, "metrics endpoint stopped");
                    }
                });
                tracing::info!(%addr, "serving metrics at /metrics");
                handle
            }
            None => PrometheusBuilder::new().install_recorder()?,
        };
        describe();

        // The recorder keeps idle histograms trimmed only if asked to.
        let upkeep = handle.clone();
        tokio::spawn(async move {
            let mut every = tokio::time::interval(Duration::from_secs(5));
            loop {
                every.tick().await;
                upkeep.run_upkeep();
            }
        });

        let sampler = Arc::new(Mutex::new(ProcessSampler::new()));
        let periodic = sampler.clone();
        tokio::spawn(async move {
            let mut every = tokio::time::interval(SAMPLE_EVERY);
            loop {
                every.tick().await;
                periodic.lock().unwrap().sample();
            }
        });
        Ok(Metrics { handle, sampler })
    }

    /// Takes a last process sample and renders everything in the Prometheus
    /// text format.
    pub fn render(&self) -> String {
        self.sampler.lock().unwrap().sample();
        self.handle.render()
    }
}

/// Registers help text for every metric this crate emits.
fn describe() {
    describe_counter!(
        EVENTS,
        "Valid events seen, by family (entry/dispute), kind and outcome (applied/rejected)"
    );
    describe_counter!(
        REJECTIONS,
        "Rejected events, by kind, reason and stage (router/worker)"
    );
    describe_counter!(MALFORMED, "Input records that couldn't be parsed");
    describe_counter!(WORKER_EVENTS, "Events processed, by worker (shard balance)");
    describe_gauge!(
        WORKER_QUEUE,
        "Batches queued for a worker, sampled when a batch is sent (backpressure)"
    );
    describe_counter!(
        BATCHES_SENT,
        "Batches sent to workers, by trigger (full/idle/finish)"
    );
    describe_gauge!(ACCOUNTS, "Client accounts held, by worker");
    describe_gauge!(
        TRACKED_TXS,
        "Deposits/withdrawals kept for future disputes, by worker (main memory driver)"
    );
    describe_gauge!(THREADS_CONFIGURED, "Threads configured, by stage");
    describe_gauge!(
        CPU_UTILIZATION,
        Unit::Count,
        "CPU cores busy on average since the previous sample (1.0 = one full core)"
    );
}

/// Process gauges: `metrics-process` covers CPU seconds, threads and memory;
/// a CPU utilization gauge is derived here from successive CPU times.
struct ProcessSampler {
    /// The `metrics-process` collector for the standard `process_*` gauges.
    collector: metrics_process::Collector,
    /// Wall time and CPU time at the previous sample.
    last: Option<(Instant, Duration)>,
}

impl ProcessSampler {
    /// Describes the process metrics and takes the first CPU reading.
    fn new() -> Self {
        let collector = metrics_process::Collector::default();
        collector.describe();
        ProcessSampler {
            collector,
            last: cpu_time().map(|cpu| (Instant::now(), cpu)),
        }
    }

    /// Updates the process gauges, and the CPU utilization over the time
    /// since the previous sample.
    fn sample(&mut self) {
        self.collector.collect();
        let (Some(cpu), now) = (cpu_time(), Instant::now()) else {
            return;
        };
        if let Some((then, cpu_then)) = self.last {
            let wall = now.duration_since(then).as_secs_f64();
            if wall > 0.0 {
                let busy = cpu.saturating_sub(cpu_then).as_secs_f64();
                gauge!(CPU_UTILIZATION).set(busy / wall);
            }
        }
        self.last = Some((now, cpu));
    }
}

/// User + system CPU time used by this process so far.
#[cfg(unix)]
fn cpu_time() -> Option<Duration> {
    // SAFETY: `getrusage` only writes into the zeroed struct we pass it.
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut usage) != 0 {
            return None;
        }
        usage
    };
    let tv = |t: libc::timeval| {
        Duration::from_secs(t.tv_sec as u64) + Duration::from_micros(t.tv_usec as u64)
    };
    Some(tv(usage.ru_utime) + tv(usage.ru_stime))
}

#[cfg(not(unix))]
fn cpu_time() -> Option<Duration> {
    None
}

/// Records the thread split chosen for this run.
pub fn record_threads(workers: usize, parsers: usize) {
    gauge!(THREADS_CONFIGURED, "stage" => "worker").set(workers as f64);
    gauge!(THREADS_CONFIGURED, "stage" => "parser").set(parsers as f64);
}

/// Where a transaction was rejected.
#[derive(Clone, Copy)]
pub enum Stage {
    /// By the engine's router (cross-client id rules).
    Router,
    /// By a worker's processor.
    Worker,
}

impl Stage {
    /// The `stage` metric label.
    fn as_str(self) -> &'static str {
        match self {
            Stage::Router => "router",
            Stage::Worker => "worker",
        }
    }
}

/// Counts one rejection by reason. A router rejection also counts towards
/// [`EVENTS`] here; a worker's is in its batch [`Tally`] instead.
pub fn record_rejection(kind: EventKind, reason: Rejection, stage: Stage) {
    if let Stage::Router = stage {
        counter!(EVENTS, "family" => kind.family(), "kind" => kind.as_str(), "outcome" => "rejected")
            .increment(1);
    }
    counter!(REJECTIONS, "kind" => kind.as_str(), "reason" => reason.label(), "stage" => stage.as_str())
        .increment(1);
}

/// Counts one malformed input record.
pub fn record_malformed() {
    counter!(MALFORMED).increment(1);
}

/// One batch's outcomes, counted locally by a worker.
#[derive(Default)]
pub struct Tally {
    /// Applied events, indexed by [`EventKind::index`].
    applied: [u64; EventKind::ALL.len()],
    /// Rejected events, indexed by [`EventKind::index`].
    rejected: [u64; EventKind::ALL.len()],
}

impl Tally {
    /// Counts one applied event.
    pub fn applied(&mut self, kind: EventKind) {
        self.applied[kind.index()] += 1;
    }

    /// Also report the reason with [`record_rejection`].
    pub fn rejected(&mut self, kind: EventKind) {
        self.rejected[kind.index()] += 1;
    }
}

/// A worker's metric handles, registered once so recording a batch is a few
/// atomic adds, without label lookups.
pub struct WorkerMetrics {
    /// [`EVENTS`] with `outcome="applied"`, indexed by [`EventKind::index`].
    applied: [Counter; EventKind::ALL.len()],
    /// [`EVENTS`] with `outcome="rejected"`, indexed by [`EventKind::index`].
    rejected: [Counter; EventKind::ALL.len()],
    /// [`WORKER_EVENTS`] for this worker.
    events: Counter,
    /// [`ACCOUNTS`] for this worker.
    accounts: Gauge,
    /// [`TRACKED_TXS`] for this worker.
    tracked: Gauge,
}

impl WorkerMetrics {
    /// Registers the handles for worker number `worker`.
    pub fn new(worker: usize) -> Self {
        let events = |outcome: &'static str| {
            EventKind::ALL.map(|kind| {
                counter!(EVENTS, "family" => kind.family(), "kind" => kind.as_str(), "outcome" => outcome)
            })
        };
        let worker = worker.to_string();
        WorkerMetrics {
            applied: events("applied"),
            rejected: events("rejected"),
            events: counter!(WORKER_EVENTS, "worker" => worker.clone()),
            accounts: gauge!(ACCOUNTS, "worker" => worker.clone()),
            tracked: gauge!(TRACKED_TXS, "worker" => worker),
        }
    }

    /// Adds a batch's tally, and samples the processor's size.
    pub fn record(&self, tally: &Tally, processor: &EventProcessor) {
        let mut total = 0;
        for kind in EventKind::ALL {
            let (applied, rejected) = (tally.applied[kind.index()], tally.rejected[kind.index()]);
            if applied > 0 {
                self.applied[kind.index()].increment(applied);
            }
            if rejected > 0 {
                self.rejected[kind.index()].increment(rejected);
            }
            total += applied + rejected;
        }
        self.events.increment(total);
        self.accounts.set(processor.account_count() as f64);
        self.tracked.set(processor.entry_count() as f64);
    }
}

/// Why a batch was sent to a worker. The declaration order must match the
/// labels in [`FlushMetrics::new`], which are indexed by `trigger as usize`.
#[derive(Clone, Copy)]
pub enum Flush {
    /// The batch reached the batch size.
    Full,
    /// The source went quiet with events waiting.
    Idle,
    /// The run ended.
    Finish,
}

/// Counter handles for batches sent, one per [`Flush`] trigger.
pub struct FlushMetrics([Counter; 3]);

impl FlushMetrics {
    /// Registers one counter per trigger.
    pub fn new() -> Self {
        FlushMetrics(["full", "idle", "finish"].map(|t| counter!(BATCHES_SENT, "trigger" => t)))
    }

    /// Counts one batch sent for `trigger`.
    pub fn record(&self, trigger: Flush) {
        self.0[trigger as usize].increment(1);
    }
}

/// Gauge for how many batches wait in a worker's queue.
pub fn queue_gauge(worker: usize) -> Gauge {
    gauge!(WORKER_QUEUE, "worker" => worker.to_string())
}
