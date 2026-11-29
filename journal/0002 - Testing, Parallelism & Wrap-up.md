# Testing, Parallelism & Wrap-up
Last time I added roughly the data models I was meant to use.
This entry covers everything after that:
1. A CSV reader that reads the file as a stream, behind a configurable source (CSV by default)
2. Tests, especially for the processor
3. Parallel processing
4. The export layer, instrumentation, an E2E script and the README

I also wanted to review what I did before against these scenarios:
1. Repeated transaction ids
2. Dispute over a transaction that's currently disputed
3. Dispute/resolve/chargeback over a transaction that was already resolved/charged back
4. Transactions for clients after a chargeback happened (entries and disputes)
5. Transactions that have a client but dispute other client's transactions
6. Transactions that withdraw more than available

## Open questions
New questions that came up after entry 0001, and what I decided.

> Can a withdrawal take more than `available`?

No: it's rejected and nothing changes. Held funds can't be withdrawn either.

> Does a rejected withdrawal use up its transaction id?

Yes. Any deposit or withdrawal that's *rejected* (insufficient funds, a locked account,
overflow) uses up its id: it was used by a real request, so a later transaction reusing it is
rejected, and it can't be disputed (it moved no money). Only events that *fail* (malformed rows,
reused ids) leave no trace.

As a more general rule: if a transaction is rejected (valid transaction, rejected outcome), the id
is claimed; else it's not.

> Are transaction ids unique across clients, or per client?

Across clients. A deposit or withdrawal that reuses an id is rejected, whoever used it first. With
parallel processing, the router enforces this (see [Sharding by client](#sharding-by-client)).

> Can a client dispute, resolve or charge back another client's transaction?

No, it's rejected. A dispute is the client's claim, per the spec, so it has to come from the
owner.

In real life, resolves and chargebacks would come from the bank or payment partner rather
than the client; in this format every row has a client, so I require it to match the owner too.

> What if a dispute references a transaction that doesn't exist?

Ignore it, per the spec.

> Can a transaction be disputed again after it was resolved or charged back?

No. A transaction's state only moves forward: undisputed → disputed → resolved or charged back. 
A resolve or chargeback needs an open dispute.

This is also why a `bool` wasn't enough for this, hence `DisputedState`.

> Can a withdrawal be disputed, and what does that do?

This would be a product decision.

I went with the same logic as a deposit (`available` down, `held` up, `total` the same), applying
the spec's dispute rule literally. The spec doesn't limit disputes to deposits.

In a real system it would be different: reversing a withdrawal gives money *back* to the client, so a
disputed withdrawal would be a provisional credit, and a chargeback would credit the client.

> After a chargeback, what about disputes on the account's older transactions?

As I decided in entry 0001, once an account is locked nothing can change it, including
disputes/resolves/chargebacks on older transactions.

A consequence: funds that were held for another open dispute stay in `held` for good. 
If we wanted to keep settling disputes on locked accounts, it's a small change (apply the lock 
check to entries only).

My thinking is that if an account is `locked`, it would probably be under scrutiny by an agent;
hence I didn't want more movements happening to the account. It's truly frozen.

> What if a row is malformed, or the input can't be read?

A malformed row (unknown type, bad number, negative amount, missing amount) is simply logged and 
skipped.

A failure reading the input (an I/O error, or a parser thread that died) stops the run with an
error and prints nothing: some transactions are missing, so every balance could be wrong.

> Are headers and transaction types case-sensitive? Does column order matter?

Neither is case-sensitive, and columns are matched by name, so they can come in any order.
Whitespace around fields is ignored.

> What if an amount has more than 4 decimals?

It's kept at full precision while processing, and rounded to 4 decimals only on output, with
banker's rounding (half to even). It's the reasonable approach when working with money, I think.

> Should `total` be rounded on its own?

No: `available` and `held` are rounded first and `total` is their sum, so the printed row always
adds up (see [Export](#export)).

> What if a balance would overflow?

The transaction is rejected and nothing changes, instead of crashing the whole run.

I added it just to cover all scenarios, and to show that I took this into consideration.

Realistically, it's redundant. If we are talking money, we should never come even close to the 
max/min decimal representation (2^96 - 1).
A quick Google search showed that the sum of all the money in the world is approximately $662T 
(https://worldpopulationreview.com/metrics/how-much-money-is-in-the-world), whose next power of two
is 2^50.

So, we are good.

> In what order are accounts printed, and how?

In no particular order: the spec doesn't fix one, and sorting costs time.

Amounts have trailing zeros trimmed (`1.5`, not `1.5000`); just because the results might be
presented at the client directly, for example at an ATM.

> Which clients are listed?

Every client that reached a worker, even if all its transactions were rejected (it's listed with
zeros).

A client whose transactions were all rejected by the router (because they used another
client's id) never reaches a worker, so it isn't listed.

> Where should logs go?

To `stderr`: `stdout` carries the accounts CSV, so `> accounts.csv` captures only the accounts.

Ideally, two things:
1. Have logs go into a file or some other place; and leave `stderr` alone.
2. Have another export mechanism that doesn't rely on `stdout`: either write into a new CSV file
   directly, or export it to a different place and format (a database for example).

## Source & CLI
I used AI to write the CSV reader: a `TxSource` trait plus a streaming `CsvSource` (originally on
`csv-async`; see [Parsing](#parsing) for why that changed).

The CLI uses `clap`, so other sources and options can be added later: 
`cargo run -- transactions.csv` defaults to the CSV source.

## Tests
I had AI generate the tests based on the scenarios I mentioned, and asked it to suggest more:
1. Unit tests: one per scenario, plus extras (exact 4-decimal sums, withdrawing exactly the
   available amount, held funds can't be withdrawn, etc)
2. Property tests (`#[proptest]` via `test-strategy`): random event streams checked against a simple
   reference model, plus invariants (a rejected event changes nothing, `held` is never negative,
   money adds up, a locked account never changes)
3. A sample CSV with its expected output, checked end to end

I chose to keep the tests in `processor.rs`. AI put them originally in a separate folder
(`processors/tests.rs`), but I wanted the tests to be as close to the actual code as possible; since
it's confusing (and I'd argue, harder to maintain) if they are split.

It would've been fine for this toy project; but in a real codebase with thousands of files, it
would've been annoying.

## Bugs
Checking my own scenarios against the processor, I found and fixed:
1. Entries could still be disputed if the account was locked
2. Clients could dispute other clients' entries
3. Already resolved/charged back entries could be disputed again. A `bool` for "disputed" was the
   wrong design; now there's a `DisputedState` enum

The AI-generated tests caught two bugs in my code (30 of the 35 new tests failed), which I fixed by
hand:
1. I was checking for available funds within `Deposit` instead of `Withdrawal`. Oops
2. Every dispute was rejected: the duplicate-id check also ran for disputes, and a dispute always
   points at an existing tx. Double oops

Reading the code, the AI also found two concurrency problems, which it fixed at my request:
1. Deadlock (!): entries and disputes locked `entries` and `accounts` in opposite order
2. A race between checking a tx id for duplicates and inserting it

## Parallelism
### Sharding by client
My first instinct was to split processing by event type (an `EntryProcessor` and a
`DisputeProcessor`), but that's the wrong split: events MUST be ordered, and a dispute could be
processed before the entry it refers to.

What works is splitting by client, because ordering only matters _per client_.

I had AI implement it as `ShardedEngine`: N workers, each owning its own processor, with events 
routed by `client % N`.

One rule crosses clients: transaction ids are globally unique. A single router reads events in
order, records which client first used each id, and rejects entries that reuse another client's id
and disputes from a client that doesn't own the tx. With that in the router, shards share nothing,
so I replaced `DashMap` with a plain `HashMap`: no locks needed anymore.

### Batching
Benchmarks showed that sending one event at a time made more workers _slower_ (a send and a thread
wake-up per event).

Sending `Vec<Event>` batches (1024 per send) fixed that, but then adding workers didn't help 
either: only about one core was busy. A single thread reading _and_ parsing was the bottleneck.

### Parsing
So, as the AI suggested, parsing is parallel too:
1. Reader (one async task): cuts the input into ~64 KB blocks at newlines and numbers them. It
   doesn't parse, so it works on files, pipes or sockets.
2. Parsers (K threads): parse blocks in whatever order they get them.
3. Reorder: blocks are handed out strictly by sequence number, so the router still sees events in
   input order. A semaphore caps blocks in flight, so memory stays bounded.

Parsers can't send events straight to the shards, because the router needs the global order to
enforce id ownership. So it's fan-in (parsers -> router) then fan-out (router -> workers).

This is why `csv-async` was replaced by `csv`: reading stays async, but parsing is CPU-bound work on
data that's already in memory, so there's nothing to wait on, and it runs on plain threads.

A limitation though is that blocks are cut at any newline, so quoted fields with newlines aren't 
supported (they don't occur in this format anyways, so we are fine; but worth mentioning).

For live streams that are slow, partial batches are flushed after a timeout (10 ms by default), so
events don't wait forever for a batch to fill.

### Results
20M rows, chargebacks off, 8 cores:

| configuration | time |
|---|---|
| before batching, 1 worker | 15.0 s |
| batched, 1 worker, 1 parser | 5.7 s |
| 2 workers, 4 parsers | **3.0 s** |
| 4 workers, 4 parsers | 3.5 s |

Beyond ~6 threads it gets slower; the single router/reorder thread is probably the next limit.

Since `--workers` and `--parsers` both defaulted to the CPU count (oversubscribing the machine), the
defaults are now 25% of the CPUs for workers and 75% for parsers.

Chargebacks are off for benchmarking: each one locks an account for good, and the rejections that
follow (each logged to `stderr`) end up dominating the run time.

The benchmark is reproducible: `examples/gen_transactions.rs` generates a deterministic input
(fixed seed), and `scripts/bench.sh` runs a sweep of worker/parser splits and reports the best of N
runs.

## Export
The export is another trait (`AccountExport`), with CSV on `stdout` as the only implementation.

Balances keep full precision while processing and are rounded to 4 decimals only on output, using
banker's rounding (half to even), so ties don't push totals up. To check it, I changed one deposit
in the sample to 6 decimals.

Two things I changed by hand after the AI's first version:
1. It sorted the accounts before writing them. That's not needed nor wanted, so I removed it. The
   E2E script sorts both files before comparing instead.
2. Amounts are printed with trailing zeros trimmed (`1.5`, not `1.5000`), for readability.

I also suspected that computing `total = available + held` and *then* rounding could drift.

I asked the AI to find a case, and it did: `1.00004 + 1.00004` printed as `1,1,2.0001`.
Now `available` and `held` are rounded first and `total` is their sum, so the printed row always adds
up. The sample has a client for exactly that case.

## Instrumentation
### Logs
Logs go into `stderr`, since `stdout` carries the accounts.

Every skipped transaction is a WARN with `tx`, `client`, `kind` and `reason`.

The hot path only logs at TRACE. For that, the processor and router now return a typed `Rejection` 
enum instead of strings, so the reason is a field and a metric label.

### Metrics
Added metrics with the help of AI, to be consumed by a hypothetical Prometheus. It's opt-in only via
`--metrics-addr` or `--metrics-dump`.

Metrics added:
- Events by type and outcome
- Rejections by reason and stage (router or worker)
- Malformed rows
- Per-worker load
- Queue depth
- Batches by trigger
- Tracked transactions (the memory driver)
- Process CPU/threads/memory.

Workers count each batch locally and add it to the counters once per batch, so the hot path
doesn't touch shared counters. They're opt-in because installing the exporter costs about 200 ms
at startup.

## Wrap-up
- `scripts/e2e.sh` runs the real binary on the sample and diffs its output against the expected
  file. Any arguments are passed to the engine, so each configuration is one command line. The idea
  was to make this usable in a CI environment easily.
- A `README` with instructions on how to run it, the assumptions and decisions, the architecture and
its rationale, testing and instrumentation.
- A final sweep with the AI, which documented the code and found two problems I then asked it to
  fix:
  1. A failure *reading* the input (an I/O error, or a parser thread that died) was treated like a
     malformed row: logged and skipped, so the run exited 0 with balances from part of the input.
     Now sources report `Malformed` (skip the row) or `Fatal` (stop the run, print nothing).
  2. Transaction types were case-sensitive while header names weren't. Both are case-insensitive
     now.
- Decimal overflow: `rust_decimal` panics when an addition overflows (~7.9e28), so one huge deposit
  killed a worker and the whole run printed nothing. Now we use checked arithmetic:
  an event that would overflow is rejected (`overflow`) and changes nothing. A deposit is also
  rejected if `available + held` would overflow, so `total` can always be printed.
  As I mentioned before, this wouldn't be an issue in a real world application that handles money;
  but it was fairly simple to fix and cover; so I did.
- Id claims: an entry rejected on a locked account didn't claim its id in the worker, but the
  router did, so a single processor and the sharded engine disagreed. Now every rejected entry
  claims its id, and the sharded-vs-sequential property test compares against a plain processor
  (it used to copy the router's id map, which is what hid the mismatch).

## Known limitations
- Memory grows with the input: every deposit and withdrawal is kept in case it's disputed, and the
  router keeps which client owns each id. A real system would use a store or expire old entries.
- Quoted fields containing newlines aren't supported (blocks are cut at any newline).
- Output rows come in no particular order.
- Funds held when an account gets locked stay held for good (see Open questions).
- Disputes on withdrawals follow the spec literally (`available` down, `held` up, `total` the
  same), so a withdrawal that's disputed and charged back is taken from the client a second time.
  In a real system, a disputed withdrawal would more likely mean the client gets the money back.
