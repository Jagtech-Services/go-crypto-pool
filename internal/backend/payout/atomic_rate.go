// Copyright and license: see repository LICENSE (MIT).
package payout

import (
	"errors"
	"math"
	"math/big"
	"math/bits"
	"strconv"
)

// atomicRate holds an immutable ratio computed once per payout cycle.
type atomicRate struct {
	ratio *big.Rat
}

// Interpret settings like 0.29 as decimal values. SetFloat64 would instead
// preserve the nearest binary approximation, changing some integer floors.
func decimalSetting(value float64) (*big.Rat, bool) {
	return new(big.Rat).SetString(strconv.FormatFloat(value, 'g', -1, 64))
}

func shareRate(reward, target int64, multiplier float64) (atomicRate, error) {
	scale, ok := decimalSetting(multiplier)
	if reward <= 0 || target <= 0 || !ok || scale.Sign() <= 0 {
		return atomicRate{}, errors.New("payout: reward, target and share multiplier must be positive and finite")
	}
	rate := big.NewRat(reward, target)
	return atomicRate{ratio: rate.Quo(rate, scale)}, nil
}

func percentRate(percent float64) (atomicRate, error) {
	p, ok := decimalSetting(percent)
	if !ok || percent < 0 || percent > 100 {
		return atomicRate{}, errors.New("payout: percentage must be between 0 and 100")
	}
	return atomicRate{ratio: p.Quo(p, big.NewRat(100, 1))}, nil
}

var errRateOverflow = errors.New("payout: calculated amount exceeds int64")

// apply floors units times the rate. Adding half the denominator before
// division rounds to nearest with ties up, including for odd denominators.
func (r atomicRate) apply(units int64, round bool) (int64, error) {
	if units < 0 || r.ratio == nil {
		return 0, errors.New("payout: invalid rate or negative units")
	}
	n, d := r.ratio.Num(), r.ratio.Denom()
	if n.IsUint64() && d.IsUint64() {
		// The common per-share path needs no allocations. The product of
		// int64 units and a uint64 leaves room for the rounding carry.
		divisor := d.Uint64()
		hi, lo := bits.Mul64(uint64(units), n.Uint64())
		if round {
			var carry uint64
			lo, carry = bits.Add64(lo, divisor/2, 0)
			hi += carry
		}
		if hi >= divisor { // Div64 requires the quotient to fit in uint64.
			return 0, errRateOverflow
		}
		q, _ := bits.Div64(hi, lo, divisor)
		if q > math.MaxInt64 {
			return 0, errRateOverflow
		}
		return int64(q), nil
	}

	var amount, half big.Int
	amount.Mul(big.NewInt(units), n)
	if round {
		amount.Add(&amount, half.Rsh(d, 1))
	}
	amount.Quo(&amount, d)
	if !amount.IsInt64() {
		return 0, errRateOverflow
	}
	return amount.Int64(), nil
}
