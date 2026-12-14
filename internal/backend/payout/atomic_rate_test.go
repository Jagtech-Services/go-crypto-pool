// Copyright and license: see repository LICENSE (MIT).
package payout

import (
	"errors"
	"math"
	"math/big"
	"testing"
)

func TestAtomicRateShares(t *testing.T) {
	const max = math.MaxInt64
	for _, tc := range []struct {
		reward, target int64
		multiplier     float64
		units          int64
		floor, nearest int64
	}{
		{100000, 1000, 1, 9, 900, 900}, // floating division previously yielded 899
		{100000000, 1000000000, 1, 300000, 30000, 30000},
		{100, 100, 0.29, 29, 100, 100},
		{1, 3, 1, 1, 0, 0},
		{1, 3, 1, 2, 0, 1},
		{1, 2, 1, 1, 0, 1},
		{max, max - 1, 1, max - 1, max, max},
		{math.MaxUint64 / 5, 4, 1, 5, 1<<62 - 1, 1 << 62},  // rounding carries into the high word
		{4, max, 2.5, max, 1, 2},                           // denominator exceeds uint64
		{max, 11, 0.25, 1, 4 * max / 11, (4*max + 5) / 11}, // numerator exceeds uint64
		{max, 1, math.MaxFloat64, max, 0, 0},
	} {
		r, err := shareRate(tc.reward, tc.target, tc.multiplier)
		if err != nil {
			t.Fatal(err)
		}
		for round, want := range map[bool]int64{false: tc.floor, true: tc.nearest} {
			if got, err := r.apply(tc.units, round); err != nil || got != want {
				t.Errorf("%+v round=%v got %d, %v, want %d", tc, round, got, err, want)
			}
		}
	}
}

func BenchmarkAtomicRateApply(b *testing.B) {
	rate, err := shareRate(100000000, 987654321, 1.5)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := rate.apply(300000, false); err != nil {
			b.Fatal(err)
		}
	}
}

func TestAtomicRatePercent(t *testing.T) {
	for _, tc := range []struct {
		percent float64
		ratio   string
	}{
		{0, "0"}, {0.000001, "1/100000000"}, {0.29, "29/10000"},
		{15, "3/20"}, {29, "29/100"}, {50, "1/2"}, {100, "1"},
	} {
		rate, err := percentRate(tc.percent)
		if err != nil {
			t.Fatal(err)
		}
		ref, ok := new(big.Rat).SetString(tc.ratio)
		if !ok {
			t.Fatal(tc.ratio)
		}
		for _, units := range []int64{0, 1, 9, 10, 100, 10000, 50000000, math.MaxInt64} {
			for _, round := range []bool{false, true} {
				product := new(big.Rat).Mul(ref, big.NewRat(units, 1))
				if round {
					product.Add(product, big.NewRat(1, 2))
				}
				want := new(big.Int).Quo(product.Num(), product.Denom()).Int64()
				if got, err := rate.apply(units, round); err != nil || got != want {
					t.Errorf("%g%% of %d round=%v got %d, %v, want %d", tc.percent, units, round, got, err, want)
				}
			}
		}
	}
}

func TestAtomicRateOverflow(t *testing.T) {
	// (2^64 - 1) / 2 is MaxInt64 + 0.5. Only rounding overflows.
	rate, err := shareRate(math.MaxUint64/5, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := rate.apply(5, false); err != nil || got != math.MaxInt64 {
		t.Fatalf("floor = %d, %v", got, err)
	}
	if _, err := rate.apply(5, true); !errors.Is(err, errRateOverflow) {
		t.Errorf("rounded overflow: %v", err)
	}
	for _, multiplier := range []float64{1, math.SmallestNonzeroFloat64} {
		rate, err := shareRate(math.MaxInt64, 1, multiplier)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rate.apply(math.MaxInt64, false); !errors.Is(err, errRateOverflow) {
			t.Errorf("product overflow at multiplier %g: %v", multiplier, err)
		}
	}
}

func TestAtomicRateRejectsInvalidInputs(t *testing.T) {
	for _, bad := range []float64{-1, math.NaN(), math.Inf(-1), math.Inf(1)} {
		if _, err := percentRate(bad); err == nil {
			t.Errorf("accepted percentage %g", bad)
		}
		if _, err := shareRate(1, 1, bad); err == nil {
			t.Errorf("accepted multiplier %g", bad)
		}
	}
	if _, err := percentRate(100.01); err == nil {
		t.Error("accepted percentage over 100")
	}
	for _, args := range [][3]int64{{0, 1, 1}, {-1, 1, 1}, {1, 0, 1}, {1, -1, 1}, {1, 1, 0}} {
		if _, err := shareRate(args[0], args[1], float64(args[2])); err == nil {
			t.Errorf("accepted share rate %v", args)
		}
	}
	if _, err := (atomicRate{}).apply(1, false); err == nil {
		t.Error("accepted an uninitialized rate")
	}
	rate, err := percentRate(1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rate.apply(-1, true); err == nil {
		t.Error("accepted negative units")
	}
}
