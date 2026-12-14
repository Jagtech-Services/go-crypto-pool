package db

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// partitionBoundPattern parses the textual output of
// pg_get_expr(relpartbound, oid) for a RANGE partition, e.g.
// "FOR VALUES FROM ('100000') TO ('200000')".
var partitionBoundPattern = regexp.MustCompile(`FOR VALUES FROM \('?(-?\d+)'?\) TO \('?(-?\d+)'?\)`)

// ValidateAlgo reports whether algo is one of the known shares/blocks
// partition-key values (see ValidAlgos).
func ValidateAlgo(algo string) error {
	for _, a := range ValidAlgos {
		if a == algo {
			return nil
		}
	}
	return fmt.Errorf("db: unknown algo %q (want one of %v)", algo, ValidAlgos)
}

// ValidatePoolType reports whether poolType is one of the known
// shares/blocks partition-key values (see ValidPoolTypes).
func ValidatePoolType(poolType string) error {
	for _, p := range ValidPoolTypes {
		if p == poolType {
			return nil
		}
	}
	return fmt.Errorf("db: unknown pool_type %q (want one of %v)", poolType, ValidPoolTypes)
}

// ValidateNetwork reports whether network is one of the known
// network column values (see ValidNetworks).
func ValidateNetwork(network string) error {
	for _, n := range ValidNetworks {
		if n == network {
			return nil
		}
	}
	return fmt.Errorf("db: unknown network %q (want one of %v)", network, ValidNetworks)
}

// ValidateCurrency reports whether currency is one of the known
// `currency` column values (see ValidCurrencies). Every write path
// that touches `balance`/`payouts`/`block_payout_credits` must state
// an explicit, valid currency -- there is deliberately no "any"/empty
// meaning here, unlike ValidateAlgo/ValidateNetwork's use in the
// handful of optional survey-style filters (e.g.
// Repository.UnresolvedPayouts) that predate the currency dimension.
func ValidateCurrency(currency string) error {
	for _, c := range ValidCurrencies {
		if c == currency {
			return nil
		}
	}
	return fmt.Errorf("db: unknown currency %q (want one of %v)", currency, ValidCurrencies)
}

// heightPartitionParent returns the name of the (algo, pool_type)
// partitioned table that owns block_height RANGE leaf partitions, e.g.
// "shares_rxt_pplns". Caller must have already validated algo/poolType.
func heightPartitionParent(algo, poolType string) string {
	return fmt.Sprintf("shares_%s_%s", strings.ToLower(algo), strings.ToLower(poolType))
}

// heightPartitionName returns the leaf partition name for the bucket
// starting at bucketStart, e.g. "shares_rxt_pplns_h000000100000". This
// convention must stay in sync with the seed partitions created in
// migrations/0001_initial_schema.up.sql.
func heightPartitionName(algo, poolType string, bucketStart int64) string {
	return fmt.Sprintf("%s_h%012d", heightPartitionParent(algo, poolType), bucketStart)
}

// BucketBounds returns the [start, end) block-height range of the bucket
// that contains height, for the given bucket size. height and bucketSize
// must both be non-negative; bucketSize must be > 0.
func BucketBounds(height, bucketSize int64) (start, end int64, err error) {
	if bucketSize <= 0 {
		return 0, 0, fmt.Errorf("db: bucketSize must be > 0, got %d", bucketSize)
	}
	if height < 0 {
		return 0, 0, fmt.Errorf("db: height must be >= 0, got %d", height)
	}
	start = (height / bucketSize) * bucketSize
	end = start + bucketSize
	return start, end, nil
}

// EnsureHeightPartition creates the block_height RANGE leaf partition
// covering height under shares_<algo>_<poolType>, if it does not already
// exist. Safe to call unconditionally on every insert path (it's a single
// idempotent DDL statement); callers doing high-throughput inserts should
// still cache "already ensured" state themselves to avoid a DDL
// round-trip per share.
//
// bucketSize is passed explicitly (rather than always reading
// HeightPartitionBucketSize) so callers can experiment with bucket sizing
// without recompiling — production code should pass
// HeightPartitionBucketSize unless deliberately testing an alternative.
func EnsureHeightPartition(ctx context.Context, pool *pgxpool.Pool, algo, poolType string, height, bucketSize int64) error {
	if err := ValidateAlgo(algo); err != nil {
		return err
	}
	if err := ValidatePoolType(poolType); err != nil {
		return err
	}
	start, end, err := BucketBounds(height, bucketSize)
	if err != nil {
		return err
	}

	parent := pgx.Identifier{heightPartitionParent(algo, poolType)}.Sanitize()
	leaf := pgx.Identifier{heightPartitionName(algo, poolType, start)}.Sanitize()

	sql := fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s PARTITION OF %s FOR VALUES FROM (%d) TO (%d)",
		leaf, parent, start, end,
	)
	if _, err := pool.Exec(ctx, sql); err != nil {
		return fmt.Errorf("db: creating height partition %s: %w", leaf, err)
	}
	return nil
}

// HeightPartition describes one existing block_height RANGE leaf
// partition under a shares_<algo>_<poolType> parent.
type HeightPartition struct {
	Schema     string
	Name       string
	RangeStart int64
	RangeEnd   int64 // exclusive upper bound
}

// ListHeightPartitions returns every existing block_height leaf partition
// under shares_<algo>_<poolType>, ordered by range start.
func ListHeightPartitions(ctx context.Context, pool *pgxpool.Pool, algo, poolType string) ([]HeightPartition, error) {
	if err := ValidateAlgo(algo); err != nil {
		return nil, err
	}
	if err := ValidatePoolType(poolType); err != nil {
		return nil, err
	}

	parent := heightPartitionParent(algo, poolType)
	rows, err := pool.Query(ctx, `
		SELECT n.nspname, c.relname, pg_get_expr(c.relpartbound, c.oid) AS bound
		FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE i.inhparent = to_regclass($1)
	`, parent)
	if err != nil {
		return nil, fmt.Errorf("db: listing height partitions for %s: %w", parent, err)
	}
	defer rows.Close()

	var out []HeightPartition
	for rows.Next() {
		var schema, name, bound string
		if err := rows.Scan(&schema, &name, &bound); err != nil {
			return nil, fmt.Errorf("db: scanning height partition row: %w", err)
		}
		m := partitionBoundPattern.FindStringSubmatch(bound)
		if m == nil {
			// DEFAULT partition or unexpected bound shape - skip rather
			// than fail the whole listing.
			continue
		}
		start, err := strconv.ParseInt(m[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("db: parsing partition bound start %q: %w", m[1], err)
		}
		end, err := strconv.ParseInt(m[2], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("db: parsing partition bound end %q: %w", m[2], err)
		}
		out = append(out, HeightPartition{Schema: schema, Name: name, RangeStart: start, RangeEnd: end})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterating height partitions for %s: %w", parent, err)
	}
	slices.SortFunc(out, func(a, b HeightPartition) int { return cmp.Compare(a.RangeStart, b.RangeStart) })
	return out, nil
}

// SkippedPartition identifies the earliest pending block protecting a
// bucket. A PPLNS block may depend on shares from an earlier bucket.
type SkippedPartition struct {
	Name       string
	RangeStart int64
	RangeEnd   int64

	BlockID     int64
	BlockHeight int64
}

// PPLNS walks backwards from the finding height until it fills the
// reward or reaches height 1. Other payout modes read a single height.
func pendingBlockUsingPartition(ctx context.Context, tx pgx.Tx, algo, poolType string, p HeightPartition) (*SkippedPartition, error) {
	const stmt = `
		SELECT id, height
		FROM blocks
		WHERE algo = $1 AND pool_type = $2 AND unlocked = FALSE
		  AND height >= $3 AND ($2 = 'PPLNS' OR height < $4)
		ORDER BY height, id
		LIMIT 1`
	block := &SkippedPartition{Name: p.Name, RangeStart: p.RangeStart, RangeEnd: p.RangeEnd}
	err := tx.QueryRow(ctx, stmt, algo, poolType, p.RangeStart, p.RangeEnd).Scan(&block.BlockID, &block.BlockHeight)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("db: checking pending blocks for %s/%s bucket [%d,%d): %w", algo, poolType, p.RangeStart, p.RangeEnd, err)
	}
	return block, nil
}

// RetainPartitions returns whole buckets below the exclusive cutoff that
// were dropped (or would be dropped in dry-run mode). The caller bounds the
// cutoff by the network's chain tip. Buckets with unresolved blocks remain
// available for payout, and can be reconsidered on the next pass.
func RetainPartitions(ctx context.Context, pool *pgxpool.Pool, algo, poolType, network string, belowHeight int64, dryRun bool) (dropped []string, skipped []SkippedPartition, err error) {
	if err := ValidateNetwork(network); err != nil {
		return nil, nil, err
	}
	partitions, err := ListHeightPartitions(ctx, pool, algo, poolType)
	if err != nil {
		return nil, nil, err
	}
	for _, p := range partitions {
		if p.RangeEnd > belowHeight {
			continue
		}
		var pending *SkippedPartition
		// One short transaction per candidate. Keep late writes out of
		// the bucket between checking its network and dropping it.
		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			// A single pending PPLNS payout can protect many large
			// buckets. Skip those before locking or scanning any shares.
			var err error
			pending, err = pendingBlockUsingPartition(ctx, tx, algo, poolType, p)
			if err != nil || pending != nil {
				return err
			}
			name := pgx.Identifier{p.Schema, p.Name}.Sanitize()
			if !dryRun {
				if _, err := tx.Exec(ctx, "LOCK TABLE "+name+" IN SHARE MODE NOWAIT"); err != nil {
					return err
				}
			}
			// The partition key omits network. A tip for one network
			// must never authorize removing another network's shares.
			var otherNetwork bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT FROM "+name+" WHERE network <> $1)", network).Scan(&otherNetwork); err != nil {
				return err
			}
			if otherNetwork {
				return fmt.Errorf("partition contains shares outside %s", network)
			}

			if dryRun {
				return nil
			}

			// Repeat the check after the scan under a lock that excludes
			// inserts and relocks. Bound the wait for DROP's DDL locks.
			if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout = '1s'"); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, "LOCK TABLE blocks IN SHARE MODE NOWAIT"); err != nil {
				return err
			}
			pending, err = pendingBlockUsingPartition(ctx, tx, algo, poolType, p)
			if err != nil || pending != nil {
				return err
			}
			_, err = tx.Exec(ctx, "DROP TABLE "+name)
			return err
		})
		if err != nil {
			return dropped, skipped, fmt.Errorf("db: evaluating partition %s: %w", p.Name, err)
		}
		if pending != nil {
			skipped = append(skipped, *pending)
		} else {
			dropped = append(dropped, p.Name)
		}
	}
	return dropped, skipped, nil
}
