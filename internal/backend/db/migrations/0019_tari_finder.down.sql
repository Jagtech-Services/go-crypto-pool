-- Roll back only after reconciling pending auxiliary rewards.
DROP TABLE rxm_tari_finds;
ALTER TABLE shares DROP COLUMN tari_block_hash;
DROP INDEX uq_blocks_verified_hash;
