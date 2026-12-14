// Copyright and license: see repository LICENSE (MIT).
package payout

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
)

// RXM work is shared across the pool, but the finding share must identify
// this particular Tari block and leaf. Primary finds and old unbound shares
// at the same Monero height cannot establish who earned a SOLO reward.
func auxiliaryFinderIndex(b MaturedBlock, rows []ShareRow) (int, error) {
	finder := -1
	for i, row := range rows {
		if !row.FoundBlock || row.PoolID != b.PoolID || row.TariBlockHash != b.Hash {
			continue
		}
		if row.Shares <= 0 || strings.TrimSpace(row.PaymentAddress) == "" {
			return -1, errors.New("payout: invalid RXM finder")
		}
		if finder >= 0 && (rows[finder].PaymentAddress != row.PaymentAddress ||
			derefPaymentID(rows[finder].PaymentID) != derefPaymentID(row.PaymentID)) {
			return -1, errors.New("payout: conflicting RXM finders")
		}
		finder = i
	}
	if finder < 0 {
		return -1, errors.New("payout: waiting for matching Tari finder share")
	}
	return finder, nil
}

// Auxiliary rates and balances are exact. The operator bears PPS variance,
// while the PPLNS window stops at one block reward. SOLO pays only the finder.
func (c *Calculator) auxiliaryCredits(ctx context.Context, b MaturedBlock) ([]BlockCredit, error) {
	if b.Algo != "RXM" || b.MergeMineChain == nil || *b.MergeMineChain != "TARI" || b.Hash == "" {
		return nil, errors.New("payout: unsupported or unidentified merge-mined reward")
	}
	if err := c.cfg.Validate(); err != nil {
		return nil, err
	}
	operator := strings.TrimSpace(c.cfg.TariFeeAddress)
	donor := strings.TrimSpace(c.cfg.TariDonationAddress)
	if operator == "" || (c.cfg.DonationPercent > 0 && donor == "") {
		return nil, errors.New("payout: missing Tari fee or enabled donation destination")
	}
	var percent float64
	multiplier := 1.0
	switch b.PoolType {
	case "SOLO":
		percent = c.cfg.SoloFeePercent
	case "PPS":
		percent = c.cfg.PPSFeePercent
	case "PPLNS":
		percent = c.cfg.PPLNSFeePercent
		multiplier = c.cfg.PPLNSShareMulti
	default:
		return nil, fmt.Errorf("payout: unsupported pool_type %q", b.PoolType)
	}
	fee, err := percentRate(percent)
	if err != nil {
		return nil, err
	}
	donation, err := percentRate(c.cfg.DonationPercent)
	if err != nil {
		return nil, err
	}
	var rate atomicRate
	if b.PoolType != "SOLO" {
		rate, err = shareRate(b.Reward, b.Difficulty, multiplier)
		if err != nil {
			return nil, err
		}
	}

	// Retain the entire payment ID, including short IDs, without joining
	// opaque address and ID strings into a possibly ambiguous map key.
	type payee struct{ address, id string }
	miners := make(map[payee]*BlockCredit)
	bucket := strings.ToLower(b.PoolType)
	var gross, fees, donations int64
	visit := func(height int64, rows []ShareRow) (bool, error) {
		if height == b.Height {
			finder, err := auxiliaryFinderIndex(b, rows)
			if err != nil {
				return false, err
			}
			switch b.PoolType {
			case "SOLO":
				rows = rows[finder : finder+1]
			case "PPLNS":
				// Newest first. A single RXM job may outlive several Tari
				// blocks. Only work up to this specific solve belongs here.
				rows = rows[finder:]
			}
		}
		for _, row := range rows {
			key := payee{row.PaymentAddress, derefPaymentID(row.PaymentID)}
			if row.Shares <= 0 || strings.TrimSpace(key.address) == "" ||
				(key.id == "" && (key.address == operator || (c.cfg.DonationPercent > 0 && key.address == donor))) {
				return false, errors.New("payout: invalid RXM share or miner identity conflicts with a Tari fee destination")
			}
			amount := b.Reward
			if b.PoolType != "SOLO" {
				value, err := rate.apply(row.Shares, false)
				if b.PoolType == "PPLNS" && (errors.Is(err, errRateOverflow) || value > b.Reward-gross) {
					value, err = b.Reward-gross, nil
				}
				if err != nil {
					return false, err
				}
				amount = value
			}
			if amount > math.MaxInt64-gross {
				return false, errRateOverflow
			}
			gross += amount
			cut, err := fee.apply(amount, false)
			if err != nil {
				return false, err
			}
			fees += cut
			if b.PoolType == "PPLNS" {
				// Match the per-share donation floor in the PPLNS contract.
				part, err := donation.apply(cut, false)
				if err != nil {
					return false, err
				}
				donations += part
			}
			if miners[key] == nil {
				miners[key] = &BlockCredit{PayoutBucket: bucket, PaymentAddress: row.PaymentAddress, PaymentID: row.PaymentID}
			}
			miners[key].Amount += amount - cut
			if b.PoolType == "PPLNS" && gross == b.Reward {
				return true, nil
			}
		}
		return false, nil
	}
	if b.PoolType == "PPLNS" {
		if err := c.walkPPLNS(ctx, b.Algo, b.Height, visit); err != nil {
			return nil, err
		}
	} else {
		rows, err := c.repo.SharesAtHeight(ctx, b.Algo, b.PoolType, b.Height)
		if err != nil {
			return nil, fmt.Errorf("payout: reading RXM work: %w", err)
		}
		if _, err := visit(b.Height, rows); err != nil {
			return nil, err
		}
	}
	if gross == 0 {
		return nil, errors.New("payout: no attributable RXM work worth an atomic unit")
	}
	if b.PoolType != "PPLNS" {
		// Round only the donated portion. The pool receives the exact
		// remainder, so a half-unit tie cannot mint an extra atomic unit.
		donations, err = donation.apply(fees, true)
		if err != nil {
			return nil, err
		}
	}
	credits := make([]BlockCredit, 0, len(miners)+2)
	for _, miner := range miners {
		credits = append(credits, *miner)
	}
	if donor != operator && c.cfg.DonationPercent > 0 {
		credits = append(credits, BlockCredit{PayoutBucket: "fees", PaymentAddress: donor, Amount: donations})
		fees -= donations
	}
	return append(credits, BlockCredit{PayoutBucket: "fees", PaymentAddress: operator, Amount: fees}), nil
}
