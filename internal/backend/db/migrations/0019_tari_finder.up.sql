-- Only a finder has a Tari block hash. Older shares lack this evidence and
-- must never be matched by RXM height alone. Keep the field nullable so
-- existing shares, including unrelated algorithms, require no backfill.
ALTER TABLE shares ADD COLUMN tari_block_hash TEXT
    CHECK (tari_block_hash IS NULL OR
           (algo = 'RXM' AND found_block AND block_height > 0
            AND tari_block_hash ~ '^[0-9a-f]{64}$' AND tari_block_hash <> repeat('0', 64)));

-- The original unique key distinguishes hex case, but the chain verifiers
-- compare hash bytes. If one hash has two historical IDs in the same stream,
-- stop for reconciliation without rewriting a block or picking a winner.
CREATE UNIQUE INDEX uq_blocks_verified_hash
    ON blocks (algo, network, lower(hash))
    WHERE (algo IN ('RXM', 'RXT', 'C29', 'SHA3X') AND merge_mine_chain IS NULL)
       OR (algo = 'RXM' AND merge_mine_chain = 'TARI');

-- Shares are partitioned by algorithm, mode and work height. A unique
-- index on that tree cannot prevent the same hash entering two partitions.
-- Keep only the routing keys and receipt bit here, even after shares expire.
-- Either independent report can establish the attribution first.
CREATE TABLE rxm_tari_finds (
    network TEXT NOT NULL,
    hash TEXT NOT NULL,
    pool_type TEXT NOT NULL,
    pool_id INTEGER NOT NULL,
    block_height BIGINT NOT NULL,
    finder_seen BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (network, hash)
);

INSERT INTO rxm_tari_finds (network, hash, pool_type, pool_id, block_height)
    SELECT network, lower(hash), pool_type, pool_id, height
    FROM blocks WHERE algo = 'RXM' AND merge_mine_chain = 'TARI';
