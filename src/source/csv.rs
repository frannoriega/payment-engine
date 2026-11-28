use std::path::Path;

use anyhow::{Context, anyhow, bail};
use csv_async::{AsyncReader, AsyncReaderBuilder, StringRecord, Trim};
use rust_decimal::Decimal;
use tokio::{fs::File, io::AsyncRead};

use super::TxSource;
use crate::transaction::{Tx, TxType};

/// Positions of each field in a record, resolved from the header row so the
/// columns may come in any order.
struct Columns {
    tx_type: usize,
    client: usize,
    id: usize,
    amount: usize,
}

impl Columns {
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
}

/// Streams transactions out of CSV input, one record at a time.
///
/// Expects a header row naming the `type`, `client`, `tx` and (optionally)
/// `amount` columns. Whitespace around fields is ignored, and rows for
/// dispute/resolve/chargeback may omit the trailing amount.
pub struct CsvSource<R> {
    reader: AsyncReader<R>,
    columns: Columns,
    /// Reused for every row to avoid an allocation per record.
    record: StringRecord,
}

impl CsvSource<File> {
    pub async fn from_path(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        let file = File::open(path)
            .await
            .with_context(|| format!("failed to open {}", path.display()))?;
        Self::new(file).await
    }
}

impl<R: AsyncRead + Unpin + Send> CsvSource<R> {
    pub async fn new(input: R) -> anyhow::Result<Self> {
        let mut reader = AsyncReaderBuilder::new()
            .trim(Trim::All)
            .flexible(true)
            .create_reader(input);
        let columns = Columns::from_headers(reader.headers().await?)?;
        Ok(CsvSource {
            reader,
            columns,
            record: StringRecord::new(),
        })
    }

    fn parse_record(&self) -> anyhow::Result<Tx> {
        let field = |idx: usize, name: &str| {
            self.record
                .get(idx)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("missing `{name}`"))
        };
        let amount = || -> anyhow::Result<Decimal> {
            let idx = self.columns.amount;
            let raw = field(idx, "amount")?;
            let amount: Decimal = raw.parse().with_context(|| format!("invalid amount `{raw}`"))?;
            if amount.is_sign_negative() {
                bail!("negative amount `{raw}`");
            }
            Ok(amount)
        };

        let id = field(self.columns.id, "tx")?;
        let id = id.parse().with_context(|| format!("invalid tx id `{id}`"))?;
        let client = field(self.columns.client, "client")?;
        let client = client.parse().with_context(|| format!("invalid client `{client}`"))?;
        let tx_type = match field(self.columns.tx_type, "type")? {
            "deposit" => TxType::Deposit { amount: amount()? },
            "withdrawal" => TxType::Withdrawal { amount: amount()? },
            "dispute" => TxType::Dispute,
            "resolve" => TxType::Resolve,
            "chargeback" => TxType::Chargeback,
            other => bail!("unknown transaction type `{other}`"),
        };
        Ok(Tx::new(id, client, tx_type))
    }
}

impl<R: AsyncRead + Unpin + Send> TxSource for CsvSource<R> {
    async fn next(&mut self) -> Option<anyhow::Result<Tx>> {
        match self.reader.read_record(&mut self.record).await {
            Ok(false) => None,
            Ok(true) => {
                let line = self.record.position().map_or(0, |p| p.line());
                Some(self.parse_record().with_context(|| format!("line {line}")))
            }
            Err(e) => Some(Err(e.into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn collect(input: &str) -> Vec<anyhow::Result<Tx>> {
        let mut source = CsvSource::new(input.as_bytes()).await.unwrap();
        let mut out = Vec::new();
        while let Some(tx) = source.next().await {
            out.push(tx);
        }
        out
    }

    #[tokio::test]
    async fn parses_all_types_with_whitespace_and_missing_amounts() {
        let input = "type, client, tx, amount\n\
                     deposit, 1, 1, 1.5\n\
                     withdrawal, 1, 2, 0.5\n\
                     dispute, 1, 1,\n\
                     resolve, 1, 1\n\
                     chargeback, 1, 1,\n";
        let txs: Vec<Tx> = collect(input).await.into_iter().map(Result::unwrap).collect();
        assert_eq!(txs.len(), 5);
        assert_eq!(txs[0].amount(), Some("1.5".parse().unwrap()));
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
        let results = collect(input).await;
        assert_eq!(results.len(), 3);
        assert!(results[0].is_err());
        assert!(results[1].is_err());
        assert!(results[2].is_ok());
    }

    #[tokio::test]
    async fn columns_resolved_by_header_name() {
        let input = "tx,amount,type,client\n7,3,deposit,2\n";
        let tx = collect(input).await.pop().unwrap().unwrap();
        assert_eq!((tx.id(), tx.client()), (7, 2));
    }

    #[tokio::test]
    async fn missing_required_header_fails_on_open() {
        assert!(CsvSource::new("type,client\n".as_bytes()).await.is_err());
    }
}
