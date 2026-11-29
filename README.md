# payment-engine

A toy payments engine. It reads a CSV of transactions (deposits, withdrawals,
disputes, resolves, chargebacks), applies them to client accounts, and writes
the final state of every account as CSV on stdout.

## Running it

Requires a recent stable Rust toolchain (edition 2024).

```sh
cargo run --release -- transactions.csv > accounts.csv
```

Input looks like:

```csv
type, client, tx, amount
deposit, 1, 1, 1.0
withdrawal, 1, 2, 0.5
dispute, 1, 1,
resolve, 1, 1,
```

Output:

```csv
client,available,held,total,locked
1,0.5,0,0.5,false
```

`stdout` only ever carries the accounts CSV. 
Logs, including every skipped transaction, go to `stderr`. For a CLI that's the convention:
`stdout` is the program's data, `stderr` its diagnostics, so `> accounts.csv` captures only the
accounts. If this became a long-running service exporting somewhere else (a database, a queue),
logs could go to `stdout` as an event stream for the platform to collect, as is common for
containerised services, or straight to a log pipeline.

### Options

| Flag | Default | Meaning |
|---|---|---|
| `<INPUT>` | required | Path to the transactions file |
| `--workers N` | 25% of CPUs | Threads applying transactions (clients are sharded across them) |
| `--parsers N` | 75% of CPUs | Threads parsing the CSV |
| `--metrics-addr ADDR` | off | Serve Prometheus metrics at `http://ADDR/metrics` while running |
| `--metrics-dump` | off | Print all metrics to stderr when the run ends |
| `--source` / `--export` | `csv` / `stdout` | Extension points. Only one kind of each exists today |

If you set only one of `--workers` or `--parsers`, the other gets whatever
CPUs are left. Neither is ever below 1.

Log verbosity comes from `RUST_LOG` (default `warn`), for example
`RUST_LOG=debug cargo run -- samples/transactions.csv`.

## Assumptions and decisions

### Input
- **The header decides column order.** Columns are matched by name
  (`type`, `client`, `tx`, `amount`, case-insensitive), so they can come in any
  order. If one is missing, the run fails at startup.
- **Transaction types are case-insensitive too.** `deposit`, `Deposit` and
  `DEPOSIT` are all the same type.
- **Whitespace around fields is ignored.** Dispute, resolve and chargeback rows
  may leave out the trailing `amount`.
- **Malformed rows are skipped, not fatal.** This covers an unknown type, a
  non-numeric field, a negative amount, or a deposit or withdrawal with no
  amount. Each one is logged with its line number and the run continues.
- **A failure reading the input is fatal.** If the input can't be read
  partway through (an I/O error, or a parser that crashed), transactions are
  missing, so any balances would be wrong. The run stops with a non-zero exit
  and prints no accounts, rather than reporting results from part of the input.
- **No quoted fields that contain newlines.** The parallel parser cuts the
  input at any `\n`. This format never needs quoting.

### Amounts
- **`rust_decimal`, never floats.** Money has to be exact, and float errors
  build up over many transactions.
- **Full precision while processing, 4 decimal places on output.** Inputs with
  more than four decimals are kept as they are. Values are rounded only when
  written, with banker's rounding (half to even) so ties don't push totals up.
  `total` is `available + held`, added up from the rounded parts.
- Trailing zeros are trimmed in the output (`1.5`, not `1.5000`). The value
  is the same and easier to read.
- **Overflow is a rejection, not a crash.** `Decimal` tops out around
  7.9e28 and its `+`/`-` panic past that, which would kill a worker and lose
  every client's output. Balance updates use checked arithmetic, and an event
  that would overflow is rejected (`overflow`) and changes nothing. A deposit
  is also rejected if it would push `available + held` past the maximum, so
  `total` can always be printed. Like a refused withdrawal, an overflowing
  deposit still uses up its id. Amounts above the maximum in the input are
  already skipped as malformed by the parser.

### Transaction rules
- **A rejected transaction changes nothing.**
- **Transaction ids are globally unique.** A deposit or withdrawal that reuses
  an id is rejected, whether the earlier use was by the same client or a
  different one.
- **A rejected deposit or withdrawal still uses up its id** (refused for
  insufficient funds, on a locked account, or for overflow). It can't be
  disputed, because it never moved money. Only events that fail outright
  (malformed records, reused ids) leave no trace.
- **Withdrawals can't exceed `available`.** Held funds can't be withdrawn.
- **Disputes can push `available` below zero** if the funds were already
  spent. A chargeback can then leave the client in debt.
- **Only the client who owns a transaction can dispute, resolve or charge
  it back.** For disputes this matches the spec, which defines a dispute as
  the client's claim. Resolves and chargebacks are different: in real life
  they'd come from the bank or payment partner after investigating, not from
  the client. In this format every row carries a client id, so requiring it to
  match the transaction's owner is a consistency check that stops one client
  from touching another's money. Claims on unknown transactions are ignored, as
  the spec asks (logged and skipped).
- **The dispute lifecycle runs one way:** undisputed → disputed → resolved or
  charged back. A resolve or chargeback needs an open dispute. A transaction
  that has been settled can't be disputed again.
- **A chargeback locks the account for good.** Every later transaction on that
  account is rejected, including resolves for other disputes that were still
  open. Those funds stay in `held`, which is a known edge case and would need
  a product decision. I made the decision to disallow disputes or resolutions for locked accounts,
  but it's an easy fix if we want to allow those to happen in locked accounts.
- **Disputing a withdrawal uses the same arithmetic as disputing a deposit**
  (`available -= amount`, `held += amount`, `total` unchanged). A test pins it
  so any change has to be deliberate.
  1. This is the spec's rule applied literally, on purpose: it defines a
     dispute that way and doesn't limit disputes to deposits.
  2. In a real system it would work differently. A dispute is a claim that a
     transaction should be reversed. Reversing a deposit takes money from the
     client, which is what holding it protects against. Reversing a withdrawal
     gives money *back* to the client: the money already left, and the claim
     is that it shouldn't have. So a disputed withdrawal would be a
     provisional credit (`held += amount`, `available` unchanged, `total` up),
     a resolve would remove that credit, and a chargeback would move it into
     `available`. With the literal rule, a withdrawal that's disputed and
     charged back is taken from the client a second time.
  3. Many real systems only allow disputes on deposits. Whether withdrawals
     can be disputed at all is a product question.
- **Zero-amount deposits are accepted.** No harm, no foul.

### Output
- **Rows come out in no particular order.** The spec doesn't fix one, and
  sorting would cost time for no benefit.
- Only clients that appear in the input are listed. A client whose only
  transactions were rejected by its worker (for example, a withdrawal with
  no funds) still gets an all-zero row. A client whose transactions were all
  rejected by the router, because they used another client's id, gets no row.

## Architecture

```
            ┌──────────── CsvSource ────────────┐        ┌────────── ShardedEngine ──────────┐
 file ──▶ Reader ──blocks──▶ Parser × P ──▶ Reorder ──▶ Router ──batches──▶ Worker × W ──▶ accounts ──▶ CsvExport ──▶ stdout
        (1 async task)     (OS threads)   (by seq no.)  (id ownership,     (one EventProcessor
                                                         client % W)        per shard)
```

The pipeline has two stages with parallel inner parts. Parsing fans in, and
processing fans out.

### 1. Source: parallel parsing, in order (`src/source/csv.rs`)
- **Reader** (one async task). Reads raw bytes and cuts them into blocks of
  about 64 KB, each ending right after a newline, then numbers them. It only
  looks for `\n` and never parses, so it needs no seeking and would work the
  same on a pipe or a socket.
- **Parsers** (`--parsers` OS threads). Each takes the next block and parses
  it into transactions. Blocks finish in any order.
- **Reorder** (`CsvSource::next`). Holds finished blocks until every earlier
  block has been handed out, so transactions come out in exact input order.
- **Backpressure.** A semaphore limits blocks in flight to 4 per parser. A
  slow consumer or one slow block can't make memory grow without bound.

### 2. Engine: sharded by client (`src/engine.rs`)
Every rule except id uniqueness applies to a single client's account, so
ordering only matters *within each client*. The engine relies on that:

- **Router.** Sees events in input order and sends each one to worker
  `client % W`. All of a client's events go to the same worker, in order,
  while different clients are processed in parallel.
- **Workers** (`--workers` blocking threads). Each owns its own
  `EventProcessor`, which is two plain `HashMap`s: accounts and disputable
  entries. Shards share no state, so there are no locks.
- **Cross-client rules live in the router.** If shards enforced id uniqueness
  themselves, the result would depend on thread timing. So the router records
  which client first used each id. It rejects a deposit or withdrawal that
  reuses another client's id, and any dispute, resolve or chargeback from a
  client who doesn't own the id. Reuse by the same client is caught by that
  client's shard.
- **Batching.** Events are buffered per shard and sent as `Vec<Event>` batches
  of 1024, so channel and wake-up costs are paid once per batch instead of
  once per event. Channels are bounded at 16 batches per worker, which gives
  backpressure.
- **Idle flush.** If the source goes quiet with a partial batch waiting (a
  slow live stream, for example), that batch is sent after 10 ms. The timer is
  only set up when the source has nothing ready, so a busy source never pays
  for it.
- **Finish.** Remaining batches are flushed, queues are closed, and each
  worker returns its processor. Each client lives in exactly one shard, so
  putting all shards' accounts together gives every account exactly once.

### 3. Export (`src/export/csv.rs`)
A buffered CSV writer on stdout. It handles rounding and formatting.

### Extension points
`TxSource` (`next() -> Option<Result<Tx, SourceError>>`) and `AccountExport`
(`export(Vec<Account>)`) are async traits. A source reports two kinds of
error: `Malformed` (one record lost; the engine logs it and moves on) and
`Fatal` (the input itself failed; the engine stops). Adding a TCP stream, a queue, or a
database sink means implementing one trait and adding a CLI variant. The
engine doesn't change.

### Why this design
- **Single-threaded parsing was the bottleneck.** With one reader/parser
  thread, adding workers didn't help: only about one core was ever busy.
  Parallel parsing plus reordering fixed that while keeping the global input
  order, which the router needs to enforce id ownership. That's also why
  parsers can't send straight to the shards: the stream has to fan in to one
  ordered router before fanning out.
- **Batching mattered more than worker count.** Sending one event at a time
  made extra workers *slower*.
- **No shared mutable state.** The first version used `DashMap` to prepare for
  concurrency. Once the router handled the only cross-client rule, plain
  `HashMap`s per shard were enough.
- **Defaults are 25% workers / 75% parsers** because parsing is the heavier
  stage. Oversubscribing the CPUs measurably slowed the runs, and this split
  matched the fastest configurations on an 8-core machine.

Measured results (20M generated rows, chargebacks off, 8 cores):

| Configuration | Wall time |
|---|---|
| Unbatched, 1 worker | 15.0 s |
| Batched, 1 worker, 1 parser | 5.7 s |
| **2 workers, 4 parsers** | **3.0 s** |
| 4 workers, 4 parsers | 3.5 s |

Above about 6 threads, runs get slower. The likely next limit is the single
router/reorder thread.

### Memory
Accounts are bounded by `u16` client ids. What grows with the input is the
set of deposits and withdrawals kept around in case they're disputed later
(`payment_engine_tracked_transactions`), plus the router's map of which client
owns each id. A real system would move that into a store or expire old
entries.

## Testing

```sh
cargo test              # unit, property and integration tests (62 tests)
scripts/e2e.sh          # real binary vs samples/transactions.expected.csv
scripts/bench.sh        # throughput sweep over worker/parser splits
```

### What is covered
- **Processor rules** (`src/processor.rs`). One unit test per edge case, so a
  failure names the rule that broke: duplicate ids (same client, cross-client,
  withdrawal reusing a deposit id), rejected withdrawals using up their id,
  double disputes, claims on resolved or charged-back transactions, every kind
  of activity on locked accounts, foreign-client claims, overdrafts, held
  funds, negative `available`, exact 4-decimal arithmetic, and overflow
  (deposits, totals and disputes past `Decimal::MAX` are rejected, not panics).
- **Processor properties** (proptest, 512 cases each, with small id and client
  pools so collisions are common):
  - It accepts and rejects exactly what a deliberately plain reference model
    does, with matching balances after every step.
  - Invariants: a rejected event changes nothing, `held >= 0`, no overdraft,
    money is conserved (total = deposits − withdrawals − chargebacks), and a
    locked account never changes again.
  - Dispute followed by resolve leaves the account unchanged. A chargeback
    removes exactly the disputed amount.
- **Engine** (`src/engine.rs`). Property test: for any stream, worker count
  (1–5) and batch size (1–19), sharded results equal a single sequential
  processor's. The sample file gives the same result at every worker count and
  batch size. Cross-client id reuse is rejected by the router. Partial batches
  are flushed when a live source goes quiet. Malformed records are skipped,
  and a fatal source error stops the run.
- **CSV source** (`src/source/csv.rs`). Every transaction type (in any case), whitespace,
  missing amounts, columns in any order, a missing header, a last line with no
  trailing newline, bad rows reported as malformed with the right line number
  across blocks, a read error partway through reported as fatal, and output order that doesn't depend on parser count or block size
  (down to 1-byte blocks).
- **Export** (`src/export/csv.rs`). Rounding (nearest, half to even, negatives
  that round to zero), `total` exactly equal to the printed `available + held`
  (no rounding drift), trailing zeros trimmed, and the sample file
  run through source, engine and export, checked against
  `samples/transactions.expected.csv`.
- **Thread split** (`src/threads.rs`). Defaults, small machines, explicit
  counts, and zero raised to one.

### End-to-end
`scripts/e2e.sh` builds the release binary, runs it on
`samples/transactions.csv`, and diffs stdout against the expected file. Before
comparing, it trims spaces and sorts rows (output order isn't fixed); amounts
must match exactly as printed. Any engine
arguments you pass are forwarded, so you can check other configurations:

```sh
scripts/e2e.sh --workers 1 --parsers 1
scripts/e2e.sh --workers 4 --parsers 2 --metrics-dump
INPUT=other.csv EXPECTED=other.expected.csv scripts/e2e.sh
```

### Benchmarks
`examples/gen_transactions.rs` writes a deterministic input (fixed seed) with
a realistic mix of transaction types. `scripts/bench.sh` generates it once
into `target/bench/` and reports the best of N runs for each
`WORKERS:PARSERS` setting:

```sh
scripts/bench.sh                         # default sweep
ROWS=5000000 RUNS=5 scripts/bench.sh default 2:4 4:4
```

Chargebacks are off by default. Each one locks an account, and the rejection
logs that follow end up taking most of the run time.

## Instrumentation

### Logs (`tracing`, stderr)
| Level | What |
|---|---|
| `WARN` | Every skipped record: rejected transactions with `tx`, `client`, `kind` and `reason`, and malformed rows with their line number |
| `INFO` | Once per run: thread split, input, account count, elapsed time |
| `DEBUG` | Per batch: idle flushes, worker shutdown with account and entry counts |
| `TRACE` | Per event on the hot path. A disabled callsite costs one cached check |

Log lines from workers carry a `worker=N` span field.

### Metrics (Prometheus)
Metrics are opt-in through `--metrics-addr` (live `/metrics` endpoint) or
`--metrics-dump` (printed to stderr at exit). Without either flag, every
metric call is a no-op. They're opt-in because installing the recorder costs
about 200 ms once at startup, while its clock calibrates, and that's a lot
for a short batch run.

| Metric | Labels | Tells you |
|---|---|---|
| `payment_engine_events_total` | `family`, `kind`, `outcome` | Applied and rejected events per type |
| `payment_engine_rejections_total` | `kind`, `reason`, `stage` | Why events were rejected, and whether by the router or a worker |
| `payment_engine_malformed_records_total` | | Rows that couldn't be parsed |
| `payment_engine_worker_events_total` | `worker` | Shard balance |
| `payment_engine_worker_queue_batches` | `worker` | Queue depth (backpressure) |
| `payment_engine_batches_sent_total` | `trigger` (`full`/`idle`/`finish`) | Whether batching works as intended |
| `payment_engine_accounts` | `worker` | Accounts per shard |
| `payment_engine_tracked_transactions` | `worker` | Entries kept for disputes, the main memory driver |
| `payment_engine_threads_configured` | `stage` | The worker/parser split in use |
| `process_cpu_utilization` | | Cores busy on average (1.0 = one core), sampled every second |
| `process_*` | | CPU seconds, threads and memory, from `metrics-process` |

Rejection reasons are fixed labels (`duplicate_id`, `insufficient_funds`,
`foreign_tx`, …), which keeps cardinality bounded.

**Hot-path cost.** Workers don't update shared counters for each event. Each
worker counts its batch in a local tally and adds it to pre-registered
counter handles once per batch. Rejections are counted as they happen, since
they're rare and already pay for a `WARN` line.

```sh
cargo run --release -- big.csv --metrics-dump > /dev/null
cargo run --release -- big.csv --metrics-addr 127.0.0.1:9000 > /dev/null &
curl -s localhost:9000/metrics
```

## Layout

```
src/
  main.rs           CLI, wiring
  source/           TxSource trait + parallel CSV source
  engine.rs         ShardedEngine: router, batching, workers
  processor.rs      EventProcessor: the transaction rules
  export/           AccountExport trait + CSV writer
  telemetry.rs      logging and metrics
  threads.rs        worker/parser CPU split
  account.rs, transaction.rs, event.rs, types.rs   data model
samples/            sample input and expected output
scripts/            e2e.sh, bench.sh
examples/           gen_transactions.rs (benchmark input generator)
```
