//! CSV transactions, parsed in parallel and handed back in input order.
//!
//! The pipeline:
//!
//! 1. **Reader** (one async task): reads the raw input and cuts it into
//!    blocks of about [`CsvOptions::block_size`] bytes, always ending just
//!    after a `\n`, so no record straddles two blocks. Each block gets a
//!    sequence number. The reader only looks for newlines and doesn't parse,
//!    so it needs no seeking and works on files, pipes or sockets.
//! 2. **Parsers** ([`CsvOptions::parsers`] threads): each takes whichever
//!    block is next in the queue and parses it into transactions. They
//!    finish in any order.
//! 3. **Reorder** ([`CsvSource::next`]): parsed blocks are held until every
//!    earlier block has been handed out, so transactions come out in exact
//!    input order.
//!
//! A semaphore caps how many blocks are in flight (read but not yet handed
//! out), so a slow block or a slow consumer can't make memory grow without
//! limit.
//!
//! Assumes no field contains a newline (true for this format: there are no
//! quoted fields), since blocks are cut at any `\n`.

use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex, mpsc as std_mpsc},
};

use anyhow::{Context, anyhow, bail};
use csv::{ReaderBuilder, StringRecord, Trim};
use rust_decimal::Decimal;
use tokio::{
    fs::File,
    io::{AsyncRead, AsyncReadExt},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
};

use super::{SourceError, TxSource};
use crate::transaction::{Tx, TxType};

/// Tuning for [`CsvSource`]. Output order doesn't depend on any of it.
#[derive(Clone, Copy, Debug)]
pub struct CsvOptions {
    /// Parser threads (at least one).
    pub parsers: usize,
    /// Target block size in bytes. A block grows past this only to hold a
    /// single line longer than it.
    pub block_size: usize,
}

impl Default for CsvOptions {
    fn default() -> Self {
        CsvOptions {
            parsers: crate::threads::default_split().1,
            block_size: 64 * 1024,
        }
    }
}

/// Blocks allowed in flight per parser thread.
const IN_FLIGHT_PER_PARSER: usize = 4;

/// Positions of each field in a record, resolved from the header row so the
/// columns may come in any order.
struct Columns {
    /// Index of the `type` column.
    tx_type: usize,
    /// Index of the `client` column.
    client: usize,
    /// Index of the `tx` column.
    id: usize,
    /// Index of the `amount` column.
    amount: usize,
}

impl Columns {
    /// Finds each column by name (case-insensitive). Fails if any is
    /// missing.
    fn from_headers(headers: &StringRecord) -> anyhow::Result<Self> {
        let find = |name: &str| headers.iter().position(|h| h.eq_ignore_ascii_case(name));
        let require = |name: &str| find(name).ok_or_else(|| anyhow!("missing `{name}` column"));
        Ok(Columns {
            tx_type: require("type")?,
            client: require("client")?,
            id: require("tx")?,
            amount: require("amount")?,
        })
    }

    /// Parses one row. Fails on a missing or non-numeric field, a negative
    /// amount, an unknown type, or a deposit/withdrawal without an amount.
    /// An amount on a dispute-family row is ignored.
    fn parse(&self, record: &StringRecord) -> anyhow::Result<Tx> {
        let field = |idx: usize, name: &str| {
            record
                .get(idx)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("missing `{name}`"))
        };
        let amount = || -> anyhow::Result<Decimal> {
            let raw = field(self.amount, "amount")?;
            let amount: Decimal = raw
                .parse()
                .with_context(|| format!("invalid amount `{raw}`"))?;
            if amount.is_sign_negative() {
                bail!("negative amount `{raw}`");
            }
            Ok(amount)
        };

        let id = field(self.id, "tx")?;
        let id = id
            .parse()
            .with_context(|| format!("invalid tx id `{id}`"))?;
        let client = field(self.client, "client")?;
        let client = client
            .parse()
            .with_context(|| format!("invalid client `{client}`"))?;
        // Case-insensitive, like the header names.
        let tx_type = match field(self.tx_type, "type")? {
            t if t.eq_ignore_ascii_case("deposit") => TxType::Deposit { amount: amount()? },
            t if t.eq_ignore_ascii_case("withdrawal") => TxType::Withdrawal { amount: amount()? },
            t if t.eq_ignore_ascii_case("dispute") => TxType::Dispute,
            t if t.eq_ignore_ascii_case("resolve") => TxType::Resolve,
            t if t.eq_ignore_ascii_case("chargeback") => TxType::Chargeback,
            other => bail!("unknown transaction type `{other}`"),
        };
        Ok(Tx::new(id, client, tx_type))
    }
}

/// Same settings for the header and for every block: whitespace around
/// fields is ignored, and dispute-family rows may omit the trailing amount.
fn csv_reader(data: &[u8]) -> csv::Reader<&[u8]> {
    ReaderBuilder::new()
        .has_headers(false)
        .trim(Trim::All)
        .flexible(true)
        .from_reader(data)
}

/// A chunk of input on its way from the reader to a parser.
struct Block {
    /// Position in the input, from 0; the reorder step sorts on it.
    seq: u64,
    /// Line number (1-based, header is line 1) of the block's first line.
    first_line: u64,
    /// Raw bytes, or the read error that ended the input.
    data: anyhow::Result<Vec<u8>>,
    /// This block's in-flight slot; passed on to its [`Parsed`].
    permit: OwnedSemaphorePermit,
}

/// A block's transactions, on their way from a parser to [`CsvSource::next`].
struct Parsed {
    /// The [`Block::seq`] it came from.
    seq: u64,
    /// One result per non-blank line, in order. Malformed records carry
    /// their line number. A read error or a parser panic is a single
    /// [`SourceError::Fatal`] instead.
    txs: Vec<Result<Tx, SourceError>>,
    /// Held until the block is handed out, to cap blocks in flight.
    permit: OwnedSemaphorePermit,
}

/// Parses every line of `block` (runs on a parser thread). A read error in
/// the block, or a panic while parsing it, becomes its only result, as a
/// [`SourceError::Fatal`]: either way, the block's transactions are lost.
fn parse_block(columns: &Columns, block: Block) -> Parsed {
    let Block {
        seq,
        first_line,
        data,
        permit,
    } = block;
    let txs = match data {
        Err(e) => vec![Err(SourceError::Fatal(e))],
        // Catching the panic keeps the thread alive and, more importantly,
        // still sends this block, so the reorder step reports it at its place
        // in the input instead of waiting for a block that never comes.
        Ok(data) => std::panic::catch_unwind(|| parse_records(columns, first_line, &data))
            .unwrap_or_else(|_| {
                vec![Err(SourceError::Fatal(anyhow!(
                    "failed to parse block {seq}: parser panicked"
                )))]
            }),
    };
    Parsed { seq, txs, permit }
}

/// Parses the records in `data`, whose first line is line `first_line` of
/// the input. Each bad record becomes a [`SourceError::Malformed`] naming
/// its line.
fn parse_records(columns: &Columns, first_line: u64, data: &[u8]) -> Vec<Result<Tx, SourceError>> {
    let mut reader = csv_reader(data);
    let mut record = StringRecord::new();
    let mut txs = Vec::new();
    loop {
        let tx = match reader.read_record(&mut record) {
            Ok(false) => break,
            Ok(true) => columns.parse(&record),
            Err(e) => Err(e.into()),
        };
        // The csv crate reports where it *started looking* for the record,
        // before skipping blank lines, so its line and byte can point at a
        // blank line before the record. Skip those (a record never starts
        // with a newline), then count newlines. Only bad records pay for
        // this.
        txs.push(
            tx.with_context(|| {
                let mut offset = record
                    .position()
                    .map_or(0, |p| p.byte() as usize)
                    .min(data.len());
                while matches!(data.get(offset), Some(b'\n' | b'\r')) {
                    offset += 1;
                }
                let line =
                    first_line + data[..offset].iter().filter(|&&b| b == b'\n').count() as u64;
                format!("line {line}")
            })
            .map_err(SourceError::Malformed),
        );
    }
    txs
}

/// Where a block of target size `min_len` should end: just after the first
/// newline at or past byte `min_len`, so a block is at least that long and
/// holds only whole lines.
fn block_end(buf: &[u8], min_len: usize) -> Option<usize> {
    let start = min_len.saturating_sub(1);
    let i = buf.get(start..)?.iter().position(|&b| b == b'\n')?;
    Some(start + i + 1)
}

/// Reads from `input` until `buf` holds a whole block of target size
/// `min_len` (see [`block_end`]), or the input ends. Returns whether it ended.
async fn fill(
    input: &mut (impl AsyncRead + Unpin),
    buf: &mut Vec<u8>,
    min_len: usize,
) -> std::io::Result<bool> {
    while block_end(buf, min_len).is_none() {
        buf.reserve(min_len.max(4096));
        if input.read_buf(buf).await? == 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Reader task: cuts `input` (after the header) into newline-aligned blocks.
async fn read_blocks(
    mut input: impl AsyncRead + Unpin,
    mut carry: Vec<u8>,
    block_size: usize,
    in_flight: Arc<Semaphore>,
    blocks: std_mpsc::Sender<Block>,
) {
    let (mut seq, mut first_line) = (0, 2);
    loop {
        let Ok(permit) = in_flight.clone().acquire_owned().await else {
            return;
        };
        let mut buf = std::mem::take(&mut carry);
        let (data, done) = match fill(&mut input, &mut buf, block_size).await {
            Err(e) => (
                Err(anyhow::Error::new(e).context("failed to read input")),
                true,
            ),
            Ok(eof) => {
                // The bytes past the block's end start the next block.
                if let Some(end) = block_end(&buf, block_size) {
                    carry = buf.split_off(end);
                }
                (Ok(buf), eof)
            }
        };
        if matches!(&data, Ok(d) if d.is_empty()) {
            return;
        }
        let lines = data
            .as_ref()
            .map_or(0, |d| d.iter().filter(|&&b| b == b'\n').count() as u64);
        // At EOF, `carry` may still hold several blocks' worth of lines.
        let done = done && carry.is_empty();
        if blocks
            .send(Block {
                seq,
                first_line,
                data,
                permit,
            })
            .is_err()
            || done
        {
            return; // parsers are gone (source dropped), or the input ended
        }
        seq += 1;
        first_line += lines;
    }
}

/// Streams transactions out of CSV input, parsing in parallel.
///
/// Expects a header row naming the `type`, `client`, `tx` and `amount`
/// columns, in any order. Whitespace around fields is ignored, and rows for
/// dispute/resolve/chargeback may omit the trailing amount.
pub struct CsvSource {
    /// Parsed blocks from the parser threads, in completion order.
    parsed: mpsc::UnboundedReceiver<Parsed>,
    /// Parsed blocks that arrived before an earlier one, by sequence number.
    ready: BTreeMap<u64, Parsed>,
    /// Sequence number of the next block to hand out.
    next_seq: u64,
    /// The rest of the block being handed out.
    current: std::vec::IntoIter<Result<Tx, SourceError>>,
    /// That block's in-flight permit, released when the next block starts.
    _current_permit: Option<OwnedSemaphorePermit>,
}

impl CsvSource {
    /// Opens the file at `path` and starts parsing it (see [`Self::new`]).
    pub async fn from_path(path: impl AsRef<Path>, options: CsvOptions) -> anyhow::Result<Self> {
        let path = path.as_ref();
        let file = File::open(path)
            .await
            .with_context(|| format!("failed to open {}", path.display()))?;
        Self::new(file, options).await
    }

    /// Reads the header, then starts the reader task and parser threads.
    /// Must be called within a Tokio runtime.
    pub async fn new(
        mut input: impl AsyncRead + Unpin + Send + 'static,
        options: CsvOptions,
    ) -> anyhow::Result<Self> {
        let mut buf = Vec::new();
        fill(&mut input, &mut buf, 1)
            .await
            .context("failed to read header")?;
        let header_end = block_end(&buf, 1).unwrap_or(buf.len());
        let carry = buf.split_off(header_end);
        let mut header = StringRecord::new();
        if !csv_reader(&buf).read_record(&mut header)? {
            bail!("missing header row");
        }
        let columns = Arc::new(Columns::from_headers(&header)?);

        let parsers = options.parsers.max(1);
        let in_flight = Arc::new(Semaphore::new(parsers * IN_FLIGHT_PER_PARSER));
        let (block_tx, block_rx) = std_mpsc::channel::<Block>();
        let block_rx = Arc::new(Mutex::new(block_rx));
        // Unbounded is fine: the semaphore already caps blocks in flight.
        let (parsed_tx, parsed) = mpsc::unbounded_channel();

        for _ in 0..parsers {
            let (columns, block_rx, parsed_tx) =
                (columns.clone(), block_rx.clone(), parsed_tx.clone());
            std::thread::spawn(move || {
                loop {
                    // The lock is only held while waiting for the next block.
                    let Ok(block) = block_rx.lock().unwrap().recv() else {
                        return;
                    };
                    if parsed_tx.send(parse_block(&columns, block)).is_err() {
                        return; // source dropped
                    }
                }
            });
        }
        tokio::spawn(read_blocks(
            input,
            carry,
            options.block_size.max(1),
            in_flight,
            block_tx,
        ));

        Ok(CsvSource {
            parsed,
            ready: BTreeMap::new(),
            next_seq: 0,
            current: Vec::new().into_iter(),
            _current_permit: None,
        })
    }
}

impl TxSource for CsvSource {
    /// Cancel-safe: all progress lives in `self`, and the only await is a
    /// channel receive.
    async fn next(&mut self) -> Option<Result<Tx, SourceError>> {
        loop {
            if let Some(tx) = self.current.next() {
                return Some(tx);
            }
            if let Some(block) = self.ready.remove(&self.next_seq) {
                self.next_seq += 1;
                self.current = block.txs.into_iter();
                // Releasing the previous block's permit lets the reader move on.
                self._current_permit = Some(block.permit);
                continue;
            }
            self._current_permit = None;
            match self.parsed.recv().await {
                Some(block) => {
                    self.ready.insert(block.seq, block);
                }
                // Everything sent has arrived. Blocks still waiting mean an
                // earlier one never came back. Parsers catch their panics,
                // so this shouldn't happen, but if it does, fail rather than
                // silently truncate the input.
                None if !self.ready.is_empty() => {
                    self.ready.clear();
                    return Some(Err(SourceError::Fatal(anyhow!(
                        "block {} was lost: a parser thread failed",
                        self.next_seq
                    ))));
                }
                None => return None,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The amount a deposit or withdrawal carries; `None` for the others.
    fn amount(tx: &Tx) -> Option<Decimal> {
        match tx.tx_type() {
            TxType::Deposit { amount } | TxType::Withdrawal { amount } => Some(*amount),
            _ => None,
        }
    }

    async fn collect(input: &'static str, options: CsvOptions) -> Vec<Result<Tx, SourceError>> {
        let mut source = CsvSource::new(input.as_bytes(), options).await.unwrap();
        let mut out = Vec::new();
        while let Some(tx) = source.next().await {
            out.push(tx);
        }
        out
    }

    fn opts(parsers: usize, block_size: usize) -> CsvOptions {
        CsvOptions {
            parsers,
            block_size,
        }
    }

    #[tokio::test]
    async fn parses_all_types_with_whitespace_and_missing_amounts() {
        let input = "type, client, tx, amount\n\
                     deposit, 1, 1, 1.5\n\
                     withdrawal, 1, 2, 0.5\n\
                     dispute, 1, 1,\n\
                     resolve, 1, 1\n\
                     chargeback, 1, 1,\n";
        let txs: Vec<Tx> = collect(input, CsvOptions::default())
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        assert_eq!(txs.len(), 5);
        assert_eq!(amount(&txs[0]), Some("1.5".parse().unwrap()));
        assert!(matches!(txs[1].tx_type(), TxType::Withdrawal { .. }));
        assert!(matches!(txs[3].tx_type(), TxType::Resolve));
        assert_eq!(txs[4].id(), 1);
        assert_eq!(txs[4].client(), 1);
    }

    #[tokio::test]
    async fn bad_rows_are_errors_but_stream_continues() {
        let input = "type,client,tx,amount\n\
                     deposit,1,1,\n\
                     teleport,1,2,1\n\
                     deposit,1,3,2\n";
        let results = collect(input, CsvOptions::default()).await;
        assert_eq!(results.len(), 3);
        assert!(results[0].is_err());
        assert!(results[1].is_err());
        assert!(results[2].is_ok());
    }

    #[tokio::test]
    async fn columns_resolved_by_header_name() {
        let input = "tx,amount,type,client\n7,3,deposit,2\n";
        let tx = collect(input, CsvOptions::default())
            .await
            .pop()
            .unwrap()
            .unwrap();
        assert_eq!((tx.id(), tx.client()), (7, 2));
    }

    #[tokio::test]
    async fn missing_required_header_fails_on_open() {
        assert!(
            CsvSource::new("type,client\n".as_bytes(), CsvOptions::default())
                .await
                .is_err()
        );
        assert!(
            CsvSource::new("".as_bytes(), CsvOptions::default())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn last_line_without_newline_is_read() {
        let input = "type,client,tx,amount\ndeposit,1,1,1\ndeposit,1,2,2";
        for block_size in [1, 5, 1024] {
            let ids: Vec<_> = collect(input, opts(2, block_size))
                .await
                .into_iter()
                .map(|t| t.unwrap().id())
                .collect();
            assert_eq!(ids, [1, 2], "block size {block_size}");
        }
    }

    #[tokio::test]
    async fn errors_report_their_line_across_blocks() {
        let input = "type,client,tx,amount\n\
                     deposit,1,1,1\n\
                     deposit,1,2,1\n\
                     \n\
                     teleport,1,3,1\n\
                     deposit,1,4,1\n";
        for block_size in [1, 16, 1024] {
            let results = collect(input, opts(3, block_size)).await;
            let err = results
                .iter()
                .find_map(|r| r.as_ref().err())
                .expect("one bad row");
            assert!(
                err.to_string().contains("line 5"),
                "block size {block_size}: {err:#}"
            );
            assert_eq!(results.len(), 4, "block size {block_size}");
        }
    }

    /// Any number of parsers and any block size yields the same transactions
    /// in the same order. Tiny blocks force many blocks per file and lots of
    /// out-of-order completion.
    #[tokio::test(flavor = "multi_thread")]
    async fn output_order_is_independent_of_parsers_and_block_size() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("samples/transactions.csv");
        let summary = |txs: Vec<Result<Tx, SourceError>>| -> Vec<(u32, u16, Option<Decimal>)> {
            txs.into_iter()
                .map(|t| t.unwrap())
                .map(|t| (t.id(), t.client(), amount(&t)))
                .collect()
        };
        let mut reference = None;
        for parsers in [1, 2, 8] {
            for block_size in [1, 100, 4096, 1 << 20] {
                let mut source = CsvSource::from_path(&path, opts(parsers, block_size))
                    .await
                    .unwrap();
                let mut txs = Vec::new();
                while let Some(tx) = source.next().await {
                    txs.push(tx);
                }
                let txs = summary(txs);
                assert_eq!(txs.len(), 1003);
                match &reference {
                    None => reference = Some(txs),
                    Some(r) => assert_eq!(&txs, r, "{parsers} parsers, block size {block_size}"),
                }
            }
        }
    }

    #[tokio::test]
    async fn transaction_types_are_case_insensitive() {
        let input = "type,client,tx,amount\n\
                     Deposit,1,1,2\n\
                     WITHDRAWAL,1,2,1\n\
                     DisPute,1,1,\n";
        let txs: Vec<Tx> = collect(input, CsvOptions::default())
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        assert!(matches!(txs[0].tx_type(), TxType::Deposit { .. }));
        assert!(matches!(txs[1].tx_type(), TxType::Withdrawal { .. }));
        assert!(matches!(txs[2].tx_type(), TxType::Dispute));
    }

    /// Input that fails to read, as a disk or network error would.
    struct Broken;

    impl AsyncRead for Broken {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            _: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Err(std::io::Error::other("disk on fire")))
        }
    }

    /// A read error partway through is fatal, not a malformed record, and
    /// ends the source. Rows read before it still come out first.
    #[tokio::test]
    async fn read_errors_are_fatal_and_end_the_source() {
        let input = "type,client,tx,amount\ndeposit,1,1,1\n"
            .as_bytes()
            .chain(Broken);
        let mut source = CsvSource::new(input, opts(2, 1)).await.unwrap();
        let mut results = Vec::new();
        while let Some(tx) = source.next().await {
            results.push(tx);
        }
        assert_eq!(results.len(), 2, "{results:?}");
        assert!(results[0].is_ok());
        let Err(SourceError::Fatal(e)) = &results[1] else {
            panic!("expected a fatal error, got {:?}", results[1]);
        };
        assert!(format!("{e:#}").contains("disk on fire"), "{e:#}");
    }

    /// Malformed rows are reported as such, not as fatal.
    #[tokio::test]
    async fn bad_rows_are_malformed_not_fatal() {
        let results = collect(
            "type,client,tx,amount\nteleport,1,1,1\n",
            CsvOptions::default(),
        )
        .await;
        assert!(matches!(results[..], [Err(SourceError::Malformed(_))]));
    }
}
