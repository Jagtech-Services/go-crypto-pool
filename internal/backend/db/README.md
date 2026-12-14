# internal/backend/db

Postgres schema and Go plumbing for the go-crypto-pool backend.

## Schema

See `migrations/0001_initial_schema.up.sql` for the full DDL. Summary:

- **`shares`** — three-level DECLARATIVE PARTITION hierarchy:
  `algo` (LIST) → `pool_type` (LIST) → `block_height` (RANGE). The algo
  and pool_type levels are enumerated statically (they mirror the fixed
  `Algo`/`PoolType` enums in `internal/proto/share.proto`: `RXT/C29/SHA3X/RXM`
  and `SOLO/PPS/PPLNS/PROP`). The `block_height` RANGE leaves are **not**
  fully enumerated in the migration — only a seed bucket
  (`[0, HeightPartitionBucketSize)`) is created per algo/pool_type combo.
  Every subsequent bucket is created on demand by
  `EnsureHeightPartition` (called from `Repository.InsertShare`).

  The bucket width is `HeightPartitionBucketSize` in `db.go` — a
  **placeholder default (100000), explicitly not tuned** against real
  testnet volume yet. It's a single Go constant precisely so it can be
  changed later without a schema redesign. Retention reads the actual
  partition bounds from PostgreSQL.

- **`blocks`** — plain, unpartitioned, permanent table. No retention/
  cleanup logic; blocks are never deleted.

- **`miner_identifiers`**, **`balance`**, **`pools`**, **`ports`** —
  minimal coin-agnostic supporting tables. `balance` carries an explicit
  `algo`/`network` discriminator column (a gap in the legacy SXMR schema
  that this project's architecture review flagged). `pools`/`ports`
  carry `network` (mainnet/testnet) as a hard requirement.
  `miner_identifiers` is populated by `Repository.InsertShare` itself:
  every real, accepted share upserts its (algo, network,
  payment_address, payment_id, worker_name) identity row in the same
  DB transaction as the shares insert, advancing `last_share` to that
  share's own timestamp (never regressing it on an out-of-order/late
  submission — see `UpsertMinerIdentifier`'s doc comment). This closes
  what was previously a schema-exists-but-unused gap: nothing wrote to
  this table before.

- **`payouts`** (migration `0002_wallet_disbursements`) — a permanent,
  unpartitioned audit log of every real on-chain disbursement attempt
  made by `internal/backend/disburse.Engine` against
  `internal/backend/wallet.WalletClient`. One row per real Transfer RPC
  call (covering one or more `balance` rows via `balance_ids`), with a
  `PENDING -> SENT|FAILED` status lifecycle — see the migration file's
  own doc comment for exactly why the row is written *before* the real
  transfer call is attempted.

## Retention model for `shares`

The scheduled job and `backend retention run` use the same checks. For
a manual pass, set `-network` or `GCPOOL_NETWORK` and use the same
`GCPOOL_RETENTION_*_BLOCKS` overrides or `GCPOOL_RETENTION_BLOCKS` as
the server. The command does not load the server's TOML file. The
default preview exits nonzero and reports which buckets would drop.
Pass `-yes` to apply after reviewing the preview.

Each target needs a `network_state` sample for its own algorithm and
network from the past hour. The built-in pollers cover RXT, C29, SHA3X
and RXM. A target with no recent sample keeps all of its partitions.
This includes standalone coins without a matching poller.

The job ignores buckets starting beyond the tip, caps the exclusive
frontier at tip plus one, and subtracts the retention window. Only whole
buckets ending at or below that cutoff qualify. An unresolved block
protects its bucket. PPLNS can read backwards, so a pending PPLNS
block also protects all earlier PPLNS buckets for that algorithm.

The partition key omits network, so the job checks each remaining
candidate for other networks' shares. A mismatch stops that
target with an error. Apply holds a write-blocking lock on the old
bucket during this check. A short share lock on `blocks` protects the final
pending check and drop. A conflicting writer stops this target for the pass.
Completed drops commit one bucket at a time.

## Retention model for `hash_history`

`hash_history` (migration `0018_hash_history`) is the bounded,
Postgres-backed replacement for legacy `worker.js`'s hash-history
feature — periodic pool-wide/miner/worker hashrate and network-
difficulty samples, written by `cmd/backend`'s `runHashHistoryPoller`
(see `hashhistory.go`'s own package doc comment for the full design
writeup and `DISPATCH_BRIEF.md` for the legacy ground truth this
replaces).

Unlike `shares`' whole-partition-drop retention above, `hash_history`
retention (`Repository.PruneHashHistory`) is a **plain row-level
`DELETE ... WHERE sample_time < $1`**, backed by
`idx_hash_history_sample_time`. This is a deliberately different
mechanism from `shares`' partition-drop approach, not an oversight:
`hash_history` is small and low-cardinality by construction (at most a
few hundred `pool_type`/`network_difficulty` rows plus
`DefaultShareStatsCardinalityCap`-many (worker + miner-level) rows per
poll tick, retained for a bounded number of ticks — see
`ActiveMinerHashrates`' own cardinality cap), so a plain indexed
`DELETE` is fast enough that partition-drop's extra DDL-management
complexity buys nothing here, unlike `shares`, which is genuinely
large enough to need it.

The retention WINDOW itself is expressed as a **point count**
(`-hash-history-max-points` / `GCPOOL_HASH_HISTORY_MAX_POINTS`,
default 480 — mirroring legacy's own real `statsBufferLength=480`
config value), not a duration; `cmd/backend` computes the actual
duration passed to `PruneHashHistory` as
`maxPoints * -hash-history-interval` (480 * 60s = 8h at the defaults),
recomputed fresh on every poll tick rather than baked into the schema.

## Go package layout

- `db.go` — `Config`/`Open` (pgx pool setup), `HeightPartitionBucketSize`,
  `ValidAlgos`/`ValidPoolTypes`.
- `partition.go` — `EnsureHeightPartition`, `ListHeightPartitions`,
  `RetainPartitions`, `BucketBounds`, algo/pool_type validation.
- `repository.go` — `Repository` with `InsertShare`/`InsertBlock`. This is
  intentionally minimal (not a full CRUD surface) — schema + plumbing
  only, per the task scope.
- `stats.go` — the read-only, miner-facing query surface backing
  `internal/backend/statsapi` (hashrate-right-now, not history).
- `hashhistory.go` — the bounded hash-history feature's own
  read+write surface (see "Retention model for `hash_history`" above)
  — `PoolTypeShareStatsSince`/`ActiveMinerHashrates` (reads over
  `shares`), `InsertPoolTypeHashSample`/`InsertNetworkDifficultySample`/
  `InsertMinerHashSamples`/`PruneHashHistory` (writes to
  `hash_history`), and `PoolTypeHashHistory`/`MinerHashHistory`/
  `NetworkDifficultyHistory` (reads over `hash_history`, backing
  `internal/backend/statsapi`'s history endpoints).
- `migrate.go` applies embedded migrations and tracks them in `schema_migrations`.
- `migrations/*.sql` — hand-written migration files, `NNNN_name.up.sql` /
  `.down.sql` convention (golang-migrate-compatible naming, even though
  the current runner doesn't use golang-migrate itself).
- `integration_test.go` — Postgres-backed tests, gated on `GCPOOL_TEST_DSN`
  (skipped, not failed, when unset — see below).

## Running the integration tests

Use a disposable PostgreSQL database. These tests drop tables, apply
migrations and truncate data. CI provides a fresh PostgreSQL 16 service.
Run both packages serially because they reset the same schema.

```sh
export GCPOOL_TEST_DSN="postgres://postgres@127.0.0.1:5544/gcpool_test?sslmode=disable"
go test -race -count=1 -p 1 -v ./internal/backend/db ./cmd/backend
```

Without `GCPOOL_TEST_DSN`, the PostgreSQL tests skip.

## Known follow-ups (not in scope for this pass)

- `HeightPartitionBucketSize` is an untuned placeholder; revisit once
  real testnet share volume is observed.
- `pools`/`ports` config tables are intentionally minimal (no per-port
  vardiff curve, no pool-level fee config yet) — extend as needed.
