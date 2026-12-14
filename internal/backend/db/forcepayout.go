package db

import (
	"context"
	"errors"
	"fmt"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/currency"
)

// ErrBalanceNotFound means the requested identity and currency have
// no balance row with a positive pending amount.
var ErrBalanceNotFound = errors.New("db: balance: no payable row for that identity")

// SetForcePayout requests early payment for exactly one balance row.
// A nil payment ID matches only the empty payment ID.
func (r *Repository) SetForcePayout(ctx context.Context, algo, network, ticker, paymentAddress string, paymentID *string) error {
	if err := ValidateAlgo(algo); err != nil {
		return err
	}
	if err := ValidateNetwork(network); err != nil {
		return err
	}
	if err := currency.Validate(algo, ticker); err != nil {
		return err
	}
	if paymentAddress == "" {
		return fmt.Errorf("db: SetForcePayout: payment_address is required")
	}

	const stmt = `
		UPDATE balance
		SET force_payout = TRUE, updated_at = now()
		WHERE algo = $1 AND network = $2 AND currency = $3 AND payment_address = $4
		  AND COALESCE(payment_id, '') = COALESCE($5, '')
		  AND pending_balance > 0`
	tag, err := r.pool.Exec(ctx, stmt, algo, network, ticker, paymentAddress, paymentID)
	if err != nil {
		return fmt.Errorf("db: setting force_payout for %q: %w", paymentAddress, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrBalanceNotFound
	}
	return nil
}
