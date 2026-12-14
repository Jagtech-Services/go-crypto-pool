// Manual, ops-triggered "retention" subcommand for the backend binary:
//
//	backend retention run [-network=NETWORK] [-algo=ALGO] [-pool-type=TYPE] [-dsn=...] [-yes]
//
// This wraps the EXISTING real db.ListHeightPartitions/
// db.RetainPartitions plumbing (the same whole-partition-drop
// mechanism internal/backend/retention's scheduled poll loop uses —
// see that package's doc comment for why this is a PARTITION-DROP
// design, never row-level DELETE) via buildRetentionConfig, so a
// manual run computes exactly the same cutoff height the scheduled
// job would have used on its next tick. This file adds no new write
// path to the schema; it is strictly a human-in-the-loop trigger for
// an operator who wants to run (or preview) a cleanup pass right now
// — e.g. right after lowering GCPOOL_RETENTION_BLOCKS, or to confirm
// what the next scheduled pass will drop before it runs.
//
// Set -network or GCPOOL_NETWORK to the same network as the backend.
// Both dry runs and actual drops require a recent matching network_state row.
//
// Without -algo/-pool-type, every configured target (from the same
// GCPOOL_RETENTION_* environment variables buildRetentionConfig
// already reads) is evaluated. With -algo and -pool-type, only that
// one target is evaluated (still using its configured retention
// window; there's no way to pass an ad-hoc window on this CLI —
// that keeps this command's decision identical to what the scheduled
// job would do, rather than becoming a second, divergent place drop
// decisions can be made from).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/db"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/retention"
)

// retentionCLITimeout bounds every DB call the retention subcommand
// makes (connect + every target's list + drop calls) -- generous for
// a manual, one-off ops invocation against a real Postgres instance,
// but still bounded. Longer than blockCLITimeout since a full run can
// touch every (algo, pool_type) combination, not just one row.
const retentionCLITimeout = 2 * time.Minute

// runRetentionCommand dispatches `backend retention <subcommand> ...`.
// args is os.Args with both "backend" and "retention" already
// stripped off (i.e. args[0], if present, is the subcommand name:
// only "run" today).
func runRetentionCommand(args []string) error {
	if len(args) == 0 {
		return errors.New(`retention: missing subcommand, want "run"`)
	}
	switch args[0] {
	case "run":
		return runRetentionRun(args[1:])
	default:
		return fmt.Errorf(`retention: unrecognized subcommand %q, want "run"`, args[0])
	}
}

// runRetentionRun implements `retention run`: parse flags, connect to
// Postgres (using -dsn or GCPOOL_DB_DSN, matching run()'s own DSN
// resolution and blockcli.go's convention), build the same
// retention.Config the scheduled job would use from GCPOOL_RETENTION_*
// env vars, optionally narrow it to one -algo/-pool-type target, and
// -- only if -yes was passed -- actually call RunOnce. Without -yes,
// this prints every target's frontier/cutoff/would-drop partitions and
// returns an error (nonzero exit) without dropping anything.
func runRetentionRun(args []string) error {
	opts, err := parseRetentionRun(args)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), retentionCLITimeout)
	defer cancel()

	pool, err := db.Open(ctx, db.Config{DSN: opts.dsn})
	if err != nil {
		return fmt.Errorf("retention run: connecting to database: %w", err)
	}
	defer pool.Close()
	return runRetentionPass(ctx, retention.New(retentionRepositoryAdapter{pool: pool}, opts.cfg), opts.apply)
}

type retentionRunOptions struct {
	dsn   string
	cfg   retention.Config
	apply bool
}

func parseRetentionRun(args []string) (*retentionRunOptions, error) {
	fs := flag.NewFlagSet("backend retention run", flag.ContinueOnError)
	rawNetwork := fs.String("network", os.Getenv("GCPOOL_NETWORK"), "network used by the backend (mainnet or testnet). Required unless GCPOOL_NETWORK is set.")
	algo := fs.String("algo", "", "restrict to one algo (must be paired with -pool-type). Default: every configured target.")
	poolType := fs.String("pool-type", "", "restrict to one pool_type (must be paired with -algo). Default: every configured target.")
	dsn := fs.String("dsn", os.Getenv("GCPOOL_DB_DSN"), "Postgres DSN. Defaults to GCPOOL_DB_DSN if unset.")
	yes := fs.Bool("yes", false, "actually drop aged-out partitions. Without this flag, every target's frontier/cutoff and the partitions that WOULD be dropped are printed and nothing is written.")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "Usage: backend retention run [-network=NETWORK] [-algo=ALGO] [-pool-type=TYPE] [-dsn=...] [-yes]\n\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() != 0 {
		return nil, errors.New("retention run: unexpected positional arguments")
	}

	if (*algo == "") != (*poolType == "") {
		fs.Usage()
		return nil, errors.New("retention run: -algo and -pool-type must be set together, or both left empty")
	}
	if *algo != "" {
		if err := db.ValidateAlgo(*algo); err != nil {
			return nil, fmt.Errorf("retention run: %w", err)
		}
		if err := db.ValidatePoolType(*poolType); err != nil {
			return nil, fmt.Errorf("retention run: %w", err)
		}
	}
	if *dsn == "" {
		return nil, errors.New("retention run: no DSN: pass -dsn or set GCPOOL_DB_DSN")
	}

	network, err := parseNetwork(*rawNetwork)
	if err != nil {
		return nil, fmt.Errorf("retention run: set -network or GCPOOL_NETWORK: %w", err)
	}

	// Manual retention reads its windows from the same environment
	// variables as the backend. This subcommand does not load -config.
	retentionCfg, enabled, err := buildRetentionConfig(config{
		retentionPollInterval: envOrDuration("GCPOOL_RETENTION_POLL_INTERVAL", defaultRetentionPollInterval),
		retentionBlocks:       envOrInt64("GCPOOL_RETENTION_BLOCKS", 0),
	}, network)
	if err != nil {
		return nil, fmt.Errorf("retention run: %w", err)
	}
	if !enabled {
		return nil, errors.New("retention run: no retention window configured (set GCPOOL_RETENTION_BLOCKS or GCPOOL_RETENTION_<ALGO>_<POOL_TYPE>_BLOCKS before running this command)")
	}
	if *algo != "" {
		var narrowed []retention.Target
		for _, t := range retentionCfg.Targets {
			if t.Algo == *algo && t.PoolType == *poolType {
				narrowed = append(narrowed, t)
			}
		}
		if len(narrowed) == 0 {
			return nil, fmt.Errorf("retention run: no configured retention window for %s/%s", *algo, *poolType)
		}
		retentionCfg.Targets = narrowed
	}

	return &retentionRunOptions{dsn: *dsn, cfg: retentionCfg, apply: *yes}, nil
}

func runRetentionPass(ctx context.Context, runner *retention.Runner, apply bool) error {
	if !apply {
		log.Print("retention run: -yes not set, dry run only")
		result := runner.Preview(ctx)
		var wouldDrop int
		for _, tr := range result.Targets {
			wouldDrop += len(tr.WouldDrop)
		}
		return fmt.Errorf("retention run: dry run only: would drop %d partition(s) across %d target(s), %d target error(s) (pass -yes to apply)", wouldDrop, result.TargetsChecked, result.Errors)
	}

	result := runner.RunOnce(ctx)
	log.Printf("retention run: done: %d target(s) checked, %d partition(s) dropped, %d partition(s) skipped (unresolved block), %d error(s)",
		result.TargetsChecked, result.PartitionsDropped, result.PartitionsSkipped, result.Errors)
	if result.Errors > 0 {
		return fmt.Errorf("retention run: completed with %d target error(s)", result.Errors)
	}
	return nil
}
