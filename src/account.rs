use rust_decimal::Decimal;

// I'm making this `Copy` since it holds little information, and it's easier
// than having to explicitly clone
#[derive(Copy, Clone)]
pub struct Account {
    pub client: u16,
    pub available: Decimal,
    pub held: Decimal,
    pub locked: bool,
}

impl Account {
    pub fn empty(client: u16) -> Self {
        Account {
            client,
            available: Default::default(),
            held: Default::default(),
            locked: Default::default(),
        }
    }
}
