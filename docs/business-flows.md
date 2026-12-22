# Business Flows

What this service does, in domain terms. For how it is built, see
[technical-design.md](technical-design.md).

## Overview

An internal wallet service. It keeps customer balances, moves money between
wallets, reserves money for pending payments, and records every movement. Other
systems, such as notifications or analytics, follow along through events.

There is one currency, and every amount is a whole number of its smallest unit
(like cents).

## Concepts

| Term | Meaning |
|---|---|
| **Wallet** | An account holding one owner's money |
| **Balance** | All the money in the wallet, including held money |
| **Held amount** | The part of the balance reserved by active holds |
| **Available** | Balance minus held amount: what can be spent now |
| **Movement** | Money changing place: a deposit, withdrawal, transfer, or committed hold |
| **Hold** | A reservation with a deadline, such as "keep 50 aside until this order ships" |
| **Ledger** | The append-only record of all movements |
| **Event** | A message telling other systems about a movement or a change to a hold |

## Flows

| Flow | What happens | Refused when |
|---|---|---|
| **Open a wallet** | A new wallet starts empty | The owner name is missing |
| **Deposit** | Money enters a wallet from outside | The balance would pass the maximum |
| **Withdraw** | Money leaves a wallet to the outside | The available amount is too small |
| **Transfer** | Money moves between two wallets in one step | The sender's available amount is too small, or both wallets are the same |
| **Hold** | Money is reserved for a later payment | The available amount is too small |

### Life of a hold

Creating a hold reserves an amount for up to 24 hours. The money stays in the
balance but can no longer be spent. The hold then ends in exactly one way:

| Ending | What happens | Money moves? |
|---|---|:---:|
| **Commit** | The full amount goes to another wallet. This is the actual payment. | Yes |
| **Rollback** | The hold is cancelled and the money is available again | No |
| **Expiry** | The deadline passes and the service releases the money by itself | No |

Example: a wallet has 100 and a hold of 30 is created. The balance is still 100,
but only 70 is available. After a commit the balance is 70. After a rollback or
expiry, the full 100 is available again.

## Guarantees

- **No double charge:** each money request carries an `Idempotency-Key`. Sending
  the same request again returns the first answer and moves no more money.
- **No overdraft:** a wallet cannot spend more than its available amount, even
  when many requests arrive at once.
- **No half-finished payment:** a movement happens completely or not at all, even
  if the service crashes.
- **No lost event:** every event is kept until it is delivered. It may arrive
  late, twice, or out of order, so each one has a unique id for spotting
  duplicates. An event that can never be delivered, such as one that is too
  large, is set aside to be resent by hand.
- **Tamper evidence:** an integrity check finds movements that were edited in the
  database. It does not stop someone with full database access who also rewrites
  the records that prove the edit.
- **No stuck hold:** a hold that nobody commits or cancels expires by itself.

## Refused requests

A refused request moves no money.

| Situation | Answer |
|---|---|
| Not enough available money | Insufficient funds |
| The hold does not exist, or was already committed, cancelled or expired | Hold not active |
| The same `Idempotency-Key` with different data | Key reuse |
| The wallet does not exist | Wallet not found |
| The `Idempotency-Key` is missing | Invalid request |
| The amount is zero, negative, or not a whole number | Invalid request |
| The balance would pass the maximum | Invalid request |
| Sender and receiver are the same wallet | Invalid request |
