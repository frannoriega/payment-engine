//! Exports final account states as CSV to any [`Write`] (stdout by default).
//!
//! Balances are kept at full precision while processing; amounts are rounded
//! to four decimal places only here, on the way out. Rounding is banker's
//! rounding: an exact half goes to the even digit (0.00005 -> 0.0000,
//! 0.00015 -> 0.0002), so halves don't bias totals up across many accounts.
//! `total` is rounded from the exact sum, not summed from the rounded parts.

use std::io::Write;

use rust_decimal::{Decimal, RoundingStrategy};

use super::AccountExport;
use crate::account::Account;

/// Writes accounts as CSV to `W`. Wrap unbuffered writers (like stdout) in a
/// [`BufWriter`](std::io::BufWriter) so it's a handful of syscalls rather
/// than one per row.
pub struct CsvExport<W> {
    out: W,
}

impl<W: Write> CsvExport<W> {
    pub fn new(out: W) -> Self {
        Self { out }
    }
}

impl CsvExport<std::io::BufWriter<std::io::StdoutLock<'static>>> {
    /// Buffered CSV on stdout.
    pub fn stdout() -> Self {
        Self::new(std::io::BufWriter::new(std::io::stdout().lock()))
    }
}

impl<W: Write> AccountExport for CsvExport<W> {
    // The output is written once, at the end of the run, so a blocking write
    // inside this `async fn` doesn't hold up anything else.
    async fn export(&mut self, accounts: Vec<Account>) -> anyhow::Result<()> {
        Ok(write_accounts(&mut self.out, accounts)?)
    }
}

/// Decimal places in the output.
const DECIMALS: u32 = 4;

fn amount(value: Decimal) -> String {
    let rounded = value.round_dp_with_strategy(DECIMALS, RoundingStrategy::MidpointNearestEven);
    // Rounding has already happened, so the precision only pads with zeros.
    format!("{rounded:.prec$}", prec = DECIMALS as usize)
}

/// Writes a header and one row per account, sorted by client so the output
/// doesn't depend on how clients were spread across workers.
fn write_accounts(
    mut out: impl Write,
    accounts: impl IntoIterator<Item = Account>,
) -> std::io::Result<()> {
    let mut accounts: Vec<Account> = accounts.into_iter().collect();
    accounts.sort_unstable_by_key(|a| a.client);
    writeln!(out, "client,available,held,total,locked")?;
    for a in accounts {
        writeln!(
            out,
            "{},{},{},{},{}",
            a.client,
            amount(a.available),
            amount(a.held),
            amount(a.available + a.held),
            a.locked
        )?;
    }
    out.flush()
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::{
        engine::{EngineConfig, ShardedEngine},
        source::{CsvOptions, CsvSource},
    };

    fn d(s: &str) -> Decimal {
        s.parse().unwrap()
    }

    fn account(client: u16, available: &str, held: &str, locked: bool) -> Account {
        Account {
            client,
            available: d(available),
            held: d(held),
            locked,
        }
    }

    fn render(accounts: Vec<Account>) -> String {
        let mut out = Vec::new();
        write_accounts(&mut out, accounts).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn amounts_have_exactly_four_decimals() {
        assert_eq!(amount(d("1")), "1.0000");
        assert_eq!(amount(d("1.5")), "1.5000");
        assert_eq!(amount(d("0")), "0.0000");
        assert_eq!(amount(d("-8")), "-8.0000");
    }

    #[test]
    fn extra_decimals_are_rounded_to_nearest() {
        assert_eq!(amount(d("241.348497")), "241.3485");
        assert_eq!(amount(d("1.00004999")), "1.0000");
        assert_eq!(amount(d("1.00005001")), "1.0001");
        assert_eq!(amount(d("-1.00005001")), "-1.0001");
    }

    #[test]
    fn exact_halves_go_to_the_even_digit() {
        assert_eq!(amount(d("1.00005")), "1.0000");
        assert_eq!(amount(d("1.00015")), "1.0002");
        assert_eq!(amount(d("1.00025")), "1.0002");
        assert_eq!(amount(d("-1.00015")), "-1.0002");
        assert_eq!(amount(d("-1.00025")), "-1.0002");
    }

    #[test]
    fn negatives_that_round_to_zero_print_as_zero() {
        assert_eq!(amount(d("-0.00004")), "0.0000");
        assert_eq!(amount(d("-0.00005")), "0.0000");
    }

    #[test]
    fn total_is_rounded_from_the_exact_sum() {
        // 0.00004 + 0.00004 = 0.00008 -> 0.0001, though each part rounds to 0.
        let out = render(vec![account(1, "0.00004", "0.00004", false)]);
        assert_eq!(out.lines().nth(1), Some("1,0.0000,0.0000,0.0001,false"));
    }

    #[test]
    fn rows_are_sorted_by_client() {
        let out = render(vec![
            account(3, "1", "0", false),
            account(1, "2", "0", true),
        ]);
        assert_eq!(
            out,
            "client,available,held,total,locked\n1,2.0000,0.0000,2.0000,true\n3,1.0000,0.0000,1.0000,false\n"
        );
    }

    /// One output row, with amounts parsed so `1.5` and `1.5000` compare equal.
    fn parse_rows(csv: &str) -> Vec<(u16, Decimal, Decimal, Decimal, bool)> {
        csv.lines()
            .skip(1)
            .filter(|l| !l.trim().is_empty())
            .map(|line| {
                let f: Vec<&str> = line.split(',').map(str::trim).collect();
                (
                    f[0].parse().unwrap(),
                    d(f[1]),
                    d(f[2]),
                    d(f[3]),
                    f[4].parse().unwrap(),
                )
            })
            .collect()
    }

    /// End to end: the sample file through the engine and the writer gives
    /// the values in `samples/transactions.expected.csv`, every amount with
    /// exactly four decimals. The sample includes amounts with more than
    /// four decimals, which only the output rounds.
    #[tokio::test(flavor = "multi_thread")]
    async fn sample_csv_output_matches_expected_file() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("samples");
        let source = CsvSource::from_path(dir.join("transactions.csv"), CsvOptions::default())
            .await
            .unwrap();
        let mut engine = ShardedEngine::new(EngineConfig::default());
        engine.run(source).await.unwrap();
        let accounts = engine
            .finish()
            .await
            .unwrap()
            .iter()
            .flat_map(|p| p.accounts())
            .collect();
        let output = render(accounts);

        let expected = std::fs::read_to_string(dir.join("transactions.expected.csv")).unwrap();
        for (client, available, held, total, _) in parse_rows(&expected) {
            assert_eq!(
                available + held,
                total,
                "expected file is inconsistent for client {client}"
            );
        }
        assert_eq!(parse_rows(&output), parse_rows(&expected));
        for line in output.lines().skip(1) {
            for field in line.split(',').skip(1).take(3) {
                assert_eq!(
                    field.split('.').nth(1).map(str::len),
                    Some(4),
                    "`{field}` in `{line}`"
                );
            }
        }
    }
}
