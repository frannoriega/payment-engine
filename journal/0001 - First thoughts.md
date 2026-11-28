# First thoughts
## Requirements
I'm creating a simple payments engine that takes a CSV with a header and then a
transaction per line; and output the balances of the involved clients.

The input will look like this:
```csv
type, client, tx, amount
deposit, 1, 1, 1.0
deposit, 2, 2, 2.0
deposit, 1, 3, 2.0
withdrawal, 1, 4, 1.5
withdrawal, 2, 5, 3.0
```

Transactions are written in chronological order.
Precision for floating-point numbers is 4 digits past the decimal point.
Transaction types can be any of the following:
- Deposit
- Withdrawal
- Dispute
- Resolve
- Chargeback

So depending on the transaction type, there's different data shapes for the transcation; namely the
types "Dispute", "Resolve" and "Chargeback" don't have an "amount".

A "Dispute" can be resolved by either a "Resolve" transaction (funds are released) or a "Chargeback"
(funds are taken away). The latter locks the account.

## Open questions
> What happens if a dispute occurs but the client doesn't not have sufficient funds to substract and
> be held?

I'll assume the funds would go negative. This means however I save the client available funds
should allow negative values; ergo no unsigned types.

> What happens if other operations happen after a chargeback occurs (account locked)?

I'll treat that as a failure from upstream; and ignore it. I'll do this even for new
dispute/resolve/chargeback transactions.

## Reasoning
### Transaction
For starters, I need to model a transaction: `Tx` (and by this I mean, the raw transaction).
There are two possible models I can think of:
1. Make `Tx` an `enum`; one for each type
2. Make `Tx` a `struct`, with a `tx_type` field (which would be an `enum` of the
   different types)

I'm going to go with the 2nd option, because the transaction id and the client id are common
occurrences for all transactions.
The `tx_type` enums would then hold other information if needed (namely, just `amount` for deposit
and withdrawals).

I'm tempted to keep the `Tx` fields private and make mutations through methods only; because I want
`Tx` to be immutable from the moment they are created and as they go through the system.
So I'll do that for now, and see if that works or I need to revert that.

### Account
I need a way to keep track of the data associated with a client: available funds, held funds, and
whether their account is frozen.

The account, however, should not hold the client id: there should be another structure that maps the
client id to an account

### Amounts
There are two ways of handling amounts:
1. Using either `f32` or `f64`
2. Using a struct that holds the amount and the decimals separately

I'm choosing the 2nd option, since it allows maximum precision; whereas floating numbers carry
numerical errors which compound, which is inadmissible if we are talking about money.
For that I'll use the `rust_decimal` library.

### Events
Transactions come with different types, but their shape difference is also a semantic difference
about what they are:
- `Deposit` and `Withdraw` are essentially entries in a ledger.
- `Dispute`, `Resolve` and `Chargeback` are events that happen on (ideally) existing entries.

What can be disputed are only entries.

### Storage
There are essentially two storages at play:
- Accounts storage
- Transaction storage (for disputes)

Realistically, this will be some form of database.
For now, I'll rely on `DashMap` for the storage. My plan is to split processing by event type later
(one processor for entries, another for disputes), and both would need the same storage: disputes
have to find the entries and update the same accounts. So the storage has to be shared among
processors. While the program is single-threaded, an `Rc<RefCell<HashMap>>` would've been enough
for that; but I want to pave the way for concurrency (later), and `DashMap` will make it an easier
refactor.

I'm not really sure the storage design will stay as-is. I'll iterate later

## Upcoming
This commit will have the basic data models, but there's a lot to do still:
1. Add a CLI and build the processing pipeline
2. Add an input stream (ideally, generic) that streams a CSV file line-by-line + parser
3. Add a renderer (again, generic if possible) to display the balances at the end
4. Add tests
5. Look for places to optimize; ideally measure times and add parallelism wherever possible
