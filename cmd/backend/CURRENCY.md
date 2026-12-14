# Balances and early payout requests

Treat monetary amounts as atomic units of their stated currency. One RXM
address can have XMR rewards from Monero and XTM rewards from merge-mined
Tari. The same share stream contributes to both. RXT, SHA3X and C29 use
XTM. Standalone coins use their own ticker.

## Reading balances and history

- `GET /api/v1/stats/balance?payment_address=alice&algo=RXM` returns
  separate rows with `currency`. Add `&currency=XTM` to select one unit.
- `GET /miner/alice/stats` uses XMR for RXM by default. Use
  `/miner/alice/stats?currency=XTM` for the other leg. The selected unit
  applies to `amtDue`, `amtPaid` and `txnCount`. Hashrate and share totals
  still describe the algorithm.
- The same selector applies to `/miner/alice/payments`, `/pool/payments`
  and `last_payment` on `/pool/stats`. Filtering precedes counting and
  pagination. Miner reads include all IDs for the address unless an ID
  is provided, as in `/miner/alice.one/payments`. History describes **sent
  batches**. A batch's `value` and `fee` cover all its payees. Use balance
  rows for a miner's cumulative paid amount.
- Block list rows carry the reward currency derived from the recorded
  algorithm and merge-mining leg.

## Updating early payout clients

Send a single JSON object to `POST /user/forcePayment`. Include the
currency whenever the algorithm is RXM, even if you omit the algorithm
and accept its RXM default.

```json
{"username":"alice.one","algo":"RXM","network":"TESTNET","currency":"XMR"}
```

Single-currency algorithms can omit the currency. Invalid combinations,
empty or repeated currencies and unknown request fields return HTTP 400.
Omitting the payment ID on this write selects only the balance with no ID.
A successful response confirms the flag and its currency. The configured
wallet loop determines whether a transfer can run. The RXM/XTM leg has no
automatic transfer loop. Review outstanding flags before enabling one.

## Payout settings and monitoring

The global payout minimum and force fee retain their existing precedence.
Set `GCPOOL_<TICKER>_DISBURSE_MIN_PAYOUT_ATOMIC` or
`GCPOOL_<TICKER>_FORCE_PAYOUT_FEE_ATOMIC` to override either default
independently, including with zero. Use uppercase settlement tickers such
as XMR and XTM. Both RXM/XMR and standalone XMR use the XMR overrides.
Invalid or negative amounts fail startup. `GET /config` exposes the
effective values in `payouts_by_currency`. The legacy `min_wallet_payout`
field reports the XMR minimum. These settings do not change user records.

Keep the `currency` label in queries for `pending_balance_outstanding`,
`payout_amount_credited_total`, `disbursement_amount_sent_total`,
`disbursement_fee_total` and `disbursement_unresolved_payouts`. For
example, `sum by (network, currency) (pending_balance_outstanding)`
keeps XMR and XTM separate. No database migration is required.
