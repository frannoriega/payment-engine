//! Exports final account states as CSV to any [`Write`] (stdout by default).
//!
//! Balances are kept at full precision while processing; amounts are rounded
//! to four decimal places only here, on the way out. Rounding is banker's
//! rounding: an exact half goes to the even digit (0.00005 -> 0.0000,
//! 0.00015 -> 0.0002), so halves don't bias totals up across many accounts.
//! `total` is the sum of the *rounded* `available` and `held`, so the printed
//! row always satisfies `total == available + held` exactly. Rounding the
//! exact sum instead can drift by one unit in the last place (e.g. 1.00004 +
//! 1.00004 prints as `1,1,2.0001`).

use std::io::Write;

use rust_decimal::{Decimal, RoundingStrategy};

use super::AccountExport;
use crate::account::Account;

/// Writes accounts as CSV to `W`. Wrap unbuffered writers (like stdout) in a
/// [`BufWriter`](std::io::BufWriter) so it's a handful of syscalls rather
/// than one per row.
pub struct CsvExport<W> {
    /// Where the CSV goes. Flushed at the end of each export.
    out: W,
}

impl<W: Write> CsvExport<W> {
    /// Writes to `out` as is (no buffering added).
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

/// Rounds to [`DECIMALS`] places, half to even.
fn round(value: Decimal) -> Decimal {
    value.round_dp_with_strategy(DECIMALS, RoundingStrategy::MidpointNearestEven)
}

/// Formats an amount for output: rounded, with trailing zeros (and a bare
/// trailing `.`) trimmed, so `1.5000` prints as `1.5` and `2.0000` as `2`.
fn amount(value: Decimal) -> String {
    // `normalize` strips trailing zeros and turns `-0` into `0`. Not
    // `format!("{:.4}")`: rust_decimal panics padding a 29-digit value.
    round(value).normalize().to_string()
}

/// Writes a header and one row per account, then flushes.
fn write_accounts(
    mut out: impl Write,
    accounts: impl IntoIterator<Item = Account>,
) -> std::io::Result<()> {
    writeln!(out, "client,available,held,total,locked")?;
    for a in accounts {
        let available = round(a.available);
        let held = round(a.held);
        // Sum of two 4dp values is exact at 4dp: no further rounding, no drift.
        // The processor keeps `available + held` within `Decimal::MAX`;
        // saturating just makes sure the writer can never panic.
        let total = available.saturating_add(held);
        writeln!(
            out,
            "{},{},{},{},{}",
            a.client,
            amount(available),
            amount(held),
            amount(total),
            a.locked
        )?;
    }
    out.flush()
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, path::Path};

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
    fn extra_decimals_are_rounded_to_nearest() {
        assert_eq!(amount(d("241.348497")), "241.3485");
        assert_eq!(amount(d("1.00004999")), "1");
        assert_eq!(amount(d("1.00005001")), "1.0001");
        assert_eq!(amount(d("-1.00005001")), "-1.0001");
    }

    #[test]
    fn exact_halves_go_to_the_even_digit() {
        assert_eq!(amount(d("1.00005")), "1");
        assert_eq!(amount(d("1.00015")), "1.0002");
        assert_eq!(amount(d("1.00025")), "1.0002");
        assert_eq!(amount(d("-1.00015")), "-1.0002");
        assert_eq!(amount(d("-1.00025")), "-1.0002");
    }

    #[test]
    fn extreme_amounts_print_without_panicking() {
        let max = Decimal::MAX.to_string();
        assert_eq!(amount(Decimal::MAX), max);
        assert_eq!(amount(Decimal::MIN), format!("-{max}"));
        let out = render(vec![account(1, &max, "0", false)]);
        assert_eq!(
            out.lines().nth(1),
            Some(format!("1,{max},0,{max},false").as_str())
        );
    }

    #[test]
    fn negatives_that_round_to_zero_print_as_zero() {
        assert_eq!(amount(d("-0.00004")), "0");
        assert_eq!(amount(d("-0.00005")), "0");
    }

    #[test]
    fn total_is_exactly_available_plus_held() {
        // Exact sum 2.00008 would round to 2.0001, while each part rounds to
        // 1: the printed total must be 2, matching the printed parts.
        let out = render(vec![
            account(1, "1.00004", "1.00004", false),
            account(2, "0.00004", "0.00004", false),
            account(3, "0.00005", "0.00015", false),
            account(4, "1.00006", "-0.00006", false),
        ]);
        let rows: Vec<&str> = out.lines().skip(1).collect();
        assert_eq!(
            rows,
            [
                "1,1,1,2,false",
                "2,0,0,0,false",
                "3,0,0.0002,0.0002,false",
                "4,1.0001,-0.0001,1,false",
            ]
        );
        for (client, available, held, total, _) in parse_rows(&out) {
            assert_eq!(available + held, total, "drift for client {client}");
        }
    }

    /// One output row, with amounts parsed so `1.5` and `1.5000` compare equal.
    fn parse_rows(csv: &str) -> HashSet<(u16, Decimal, Decimal, Decimal, bool)> {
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
    /// at most four decimals. The sample includes amounts with more than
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
        for (client, available, held, total, _) in parse_rows(&output) {
            assert_eq!(available + held, total, "output drifts for client {client}");
        }
        for line in output.lines().skip(1) {
            for field in line.split(',').skip(1).take(3) {
                if let Some(digits) = field.split('.').nth(1).map(str::len) {
                    assert!(digits <= 4, "`{field}` in `{line}`")
                }
            }
        }
    }
}
