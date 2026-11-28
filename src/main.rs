mod account;
mod event;
mod processor;
mod transaction;
mod types;

// `u16` per requirements
pub type ClientId = u16;
// `u32` per requirements;
pub type TxId = u32;

fn main() {
    println!("Hello, world!");
}
