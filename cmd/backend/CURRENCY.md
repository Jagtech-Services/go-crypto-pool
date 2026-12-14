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
keeps XMR and XTM separate.

## Upgrading for RXM/Tari accounting

Apply migration `0019_tari_finder` before starting this backend. For a new
database, set `GCPOOL_DB_DSN` to the intended database and run
`backend migrate apply`. For an existing database through version 0018,
back up the database and check for historical block IDs that differ only
in the case of their hash.

```sql
SELECT algo, network, lower(hash) AS normalized_hash,
       array_agg(id ORDER BY id) AS block_ids
FROM blocks
WHERE (algo IN ('RXM', 'RXT', 'C29', 'SHA3X') AND merge_mine_chain IS NULL)
   OR (algo = 'RXM' AND merge_mine_chain = 'TARI')
GROUP BY algo, network, lower(hash)
HAVING count(*) > 1;
```

Reconcile any returned IDs against their payout records before upgrading.
The migration fails on duplicates and leaves the old records intact.
Pause ingestion and background workers for the upgrade. Allow time for
the check on existing share partitions and the unique index on blocks.
The CLI has a two-minute timeout. Test with a copy of the database first
if the tables are large.

Run `backend migrate apply`, start the new backend and then upgrade the
direct leaves. An RXM share that finds a Tari block sends the optional
protobuf field `Share.tari_block_hash` (18). Older shares still count as
ordinary work. They cannot identify the finder of a particular Tari hash.
Migration 0019 preserves their data and leaves that field null. A historical
pending reward without matching evidence needs operator reconciliation.

The two reports can arrive in either order. The first reserves the network,
Tari hash, pool ID, payout mode and RXM height. Retries with matching
attribution add no work. Conflicts return HTTP 409. If a finder has been
pruned, its retained receipt prevents a replay from reintroducing the work.
The down migration removes that protection and the finder field. Preserve
a backup and reconcile pending rewards before any rollback.

## How an RXM block earns XTM

The RXM job height selects the shares. The backend resolves the reported
Tari hash on the node at `GCPOOL_TARI_GRPC_ADDR` and uses the returned
Tari height for the canonical block, maturity and wallet lookup. Native
RXT, C29 and SHA3X reports must match their own height and proof algorithm.
The auxiliary proof must be RandomXM.

Before creating an XTM credit, the backend requires a mature canonical
block, a matching finding share, `GCPOOL_PAYOUT_TARI_FEE_ADDRESS`, and
one confirmed inbound coinbase in the configured Tari wallet. The receipt
must have the full reward and one output commitment matching a canonical
coinbase at that height. A confirmed locked receipt qualifies. A split,
missing or ambiguous receipt leaves the reward pending. A missing auxiliary
header cannot expire solely due to the RXM job's age.

| Mode | Work credited for an eligible Tari block |
| --- | --- |
| SOLO | Only the miner and payment ID on the matching finder. |
| PPLNS | Start at that finder, then walk older shares on the same network until the reward cap or the end of available work. Equal timestamps use descending insertion ID. |
| PPS | Use all PPS shares for the RXM height on that network for each eligible block. The operator bears variance and credits can exceed the block reward. |

PPS and PPLNS require the historical adjusted RandomXM target from
`GetNetworkDifficulty`. Missing or mismatched evidence leaves them pending.
The fee and donation use Tari destinations. The backend allocates whole
atomic units and deducts the donation from the fee. A committed payout
survives a failed status write. A retry rechecks the chain and finishes
the status update without crediting again.

**Wallet scope.** Setting `GCPOOL_TARI_WALLET_GRPC_ADDR` also enables the
existing automatic transfer engine for RXT, C29 and SHA3X. RXM/XTM uses
the wallet for receipt checks and metrics only. An early payout request
does not create an RXM/XTM transfer route. Primary RXM/XMR credits require
their own `GCPOOL_PAYOUT_MONERO_FEE_ADDRESS`.
