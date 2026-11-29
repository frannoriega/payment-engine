//! Generates a large, mostly valid transactions CSV for benchmarking.
//!
//! ```sh
//! cargo run --release --example gen_transactions -- 5000000 > target/bench/tx.csv
//! ```
//!
//! Arguments: `[rows] [clients] [chargebacks]` (defaults: 1,000,000 rows,
//! 10,000 clients, chargebacks on). Pass `0` as `chargebacks` to leave them
//! out. Output is deterministic (fixed seed), so runs are comparable.
//!
//! The mix is deposits, withdrawals and disputes that are resolved, plus a
//! few chargebacks. Each chargeback locks its account for good, and every
//! later row for that client is rejected (and logged), so in long files
//! rejection logging ends up dominating. Leave chargebacks out to measure
//! the pipeline itself.

use std::io::{BufWriter, Write};

/// xorshift64*: tiny and good enough for test data; avoids a `rand` dependency.
struct Rng(u64);

impl Rng {
    /// The next pseudo-random value.
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// A value in `0..n` (slightly biased, which is fine for test data).
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn main() -> std::io::Result<()> {
    let mut args = std::env::args().skip(1);
    let rows: u64 = args.next().map_or(1_000_000, |a| a.parse().expect("rows"));
    let clients: u64 = args.next().map_or(10_000, |a| a.parse().expect("clients"));
    let chargebacks = args.next().is_none_or(|a| a != "0");
    assert!(
        (1..=u16::MAX as u64 + 1).contains(&clients),
        "clients must fit in u16"
    );

    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut out = BufWriter::new(std::io::stdout().lock());
    writeln!(out, "type,client,tx,amount")?;

    let mut next_id: u32 = 1;
    // Recent deposits (id, client) that may be disputed; open disputes.
    let mut deposits: Vec<(u32, u64)> = Vec::new();
    let mut disputed: Vec<(u32, u64)> = Vec::new();

    for _ in 0..rows {
        let roll = rng.below(10_000);
        match roll {
            // 0.01%: charge back an open dispute (locks that account).
            0 if chargebacks && !disputed.is_empty() => {
                let (id, client) = disputed.swap_remove(rng.below(disputed.len() as u64) as usize);
                writeln!(out, "chargeback,{client},{id},")?;
            }
            // ~3%: resolve an open dispute.
            1..=300 if !disputed.is_empty() => {
                let (id, client) = disputed.swap_remove(rng.below(disputed.len() as u64) as usize);
                writeln!(out, "resolve,{client},{id},")?;
            }
            // 3%: dispute a recent deposit.
            301..=600 if !deposits.is_empty() => {
                let (id, client) = deposits.swap_remove(rng.below(deposits.len() as u64) as usize);
                writeln!(out, "dispute,{client},{id},")?;
                disputed.push((id, client));
            }
            // ~30%: small withdrawals, so most have the funds.
            601..=3600 => {
                let client = rng.below(clients);
                let amount = rng.below(50_000); // up to 5.0000
                writeln!(
                    out,
                    "withdrawal,{client},{next_id},{}.{:04}",
                    amount / 10_000,
                    amount % 10_000
                )?;
                next_id += 1;
            }
            // The rest: deposits.
            _ => {
                let client = rng.below(clients);
                let amount = rng.below(1_000_000); // up to 100.0000
                writeln!(
                    out,
                    "deposit,{client},{next_id},{}.{:04}",
                    amount / 10_000,
                    amount % 10_000
                )?;
                deposits.push((next_id, client));
                // Bound memory: only recent deposits stay disputable.
                if deposits.len() > 100_000 {
                    deposits.swap_remove(rng.below(deposits.len() as u64) as usize);
                }
                next_id += 1;
            }
        }
    }
    out.flush()
}
