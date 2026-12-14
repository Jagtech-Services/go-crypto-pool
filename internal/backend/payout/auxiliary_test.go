// Copyright and license: see repository LICENSE (MIT).
package payout

import (
	"maps"
	"math"
	"reflect"
	"strings"
	"testing"
)

func rxmAuxiliaryBlock(poolType string) MaturedBlock {
	chain := "TARI"
	return MaturedBlock{
		ID: 2, Hash: strings.Repeat("ab", 32), PoolID: 42, Algo: "RXM", Network: "TESTNET", MergeMineChain: &chain,
		PoolType: poolType, Height: 4, Difficulty: 100, Reward: 40_000,
	}
}

func rxmWork(b MaturedBlock, rows ...ShareRow) *fakeRepo {
	for i := range rows {
		if rows[i].FoundBlock {
			rows[i].TariBlockHash = b.Hash
			rows[i].PoolID = b.PoolID
		}
	}
	return &fakeRepo{
		sharesByKey:     map[string][]ShareRow{key(b.Algo, b.PoolType, b.Height): rows},
		currencyByBlock: map[int64]string{1: "XMR", 2: "XTM"},
	}
}

func requireAuxiliaryRefusal(t *testing.T, cfg Config, b MaturedBlock, repo *fakeRepo) {
	t.Helper()
	if result, err := New(repo, cfg).RunForMaturedBlock(t.Context(), b); err == nil || len(repo.runs) != 0 {
		t.Fatalf("want refusal before any claim, got result=%+v err=%v runs=%+v", result, err, repo.runs)
	}
}

func TestRXMAuxiliaryPaysSameWorkWithTariDestinations(t *testing.T) {
	for _, tt := range []struct {
		poolType                     string
		finder, other, fee, donation int64
	}{
		{"PPS", 15_680, 23_520, 680, 120},
		{"PPLNS", 7_920, 31_680, 340, 60},
		{"SOLO", 39_800, 0, 170, 30},
	} {
		t.Run(tt.poolType, func(t *testing.T) {
			cfg := testConfig()
			aux := rxmAuxiliaryBlock(tt.poolType)
			primary := aux
			primary.ID, primary.MergeMineChain = 1, nil
			// Both legs use exactly the same RXM rows. Separate IDs on the
			// same address must keep the two miners' earnings distinct.
			id1, id2 := "0000000000000001", "0000000000000002"
			finder := ShareRow{FoundBlock: true, Shares: 40, PaymentAddress: "miner", PaymentID: &id1}
			other := ShareRow{Shares: 60, PaymentAddress: "miner", PaymentID: &id2}
			repo := rxmWork(aux, finder, other)
			repo.soloByKey = map[string]ShareRow{key("RXM", "SOLO", aux.Height): finder}
			// The PPLNS window is 200 shares. Only half are at the find height.
			repo.sharesByKey[key("RXM", "PPLNS", aux.Height-1)] = []ShareRow{
				{Shares: 100, PaymentAddress: other.PaymentAddress, PaymentID: other.PaymentID},
			}
			calc := New(repo, cfg)
			for _, leg := range []struct {
				block                   MaturedBlock
				currency, fee, donation string
			}{
				{primary, "XMR", cfg.MoneroFeeAddress, cfg.MoneroDonationAddress},
				{aux, "XTM", cfg.TariFeeAddress, cfg.TariDonationAddress},
			} {
				b := leg.block
				bucket := strings.ToLower(tt.poolType)
				want := []BlockCredit{{PayoutBucket: bucket, PaymentAddress: "miner", PaymentID: &id1, Amount: tt.finder}}
				if tt.other != 0 {
					want = append(want, BlockCredit{PayoutBucket: bucket, PaymentAddress: "miner", PaymentID: &id2, Amount: tt.other})
				}
				want = append(want,
					BlockCredit{PayoutBucket: "fees", PaymentAddress: leg.donation, Amount: tt.donation},
					BlockCredit{PayoutBucket: "fees", PaymentAddress: leg.fee, Amount: tt.fee},
				)
				result, err := calc.RunForMaturedBlock(t.Context(), b)
				if err != nil || result.AlreadyApplied || result.Currency != leg.currency || result.Credited != len(want) || result.TotalPaid != b.Reward {
					t.Fatalf("%s payout got %+v, err=%v", leg.currency, result, err)
				}
				wantRun := BlockPayoutRun{
					BlockID: b.ID, Hash: b.Hash, PoolID: b.PoolID, MergeMineChain: b.MergeMineChain, Algo: "RXM", Network: b.Network,
					PoolType: b.PoolType, Height: b.Height, Reward: b.Reward, Credits: want,
				}
				if run := repo.runs[len(repo.runs)-1]; !reflect.DeepEqual(run, wantRun) {
					t.Fatalf("%s run = %+v, want %+v", leg.currency, run, wantRun)
				}
			}
			before := maps.Clone(repo.ledger[aux.ID])
			retry, err := calc.RunForMaturedBlock(t.Context(), aux)
			if err != nil || !retry.AlreadyApplied || retry.Currency != "" || retry.TotalPaid != aux.Reward ||
				retry.Credited != len(before) || !maps.Equal(repo.ledger[aux.ID], before) {
				t.Fatalf("auxiliary retry changed credits or counted new currency: %+v, err=%v", retry, err)
			}
		})
	}
}

func TestRXMAuxiliaryPPLNSWindowEndsAtItsOwnFinder(t *testing.T) {
	first := rxmAuxiliaryBlock("PPLNS")
	second := first
	second.ID++
	second.Hash = strings.Repeat("bc", 32)
	repo := rxmWork(first)
	// Newest first. Work after a solve cannot fill the earlier window,
	// even when two Tari blocks share an RXM height and a leaf.
	repo.sharesByKey[key("RXM", "PPLNS", first.Height)] = []ShareRow{
		{Shares: 100, PaymentAddress: "too late"},
		{FoundBlock: true, PoolID: second.PoolID, TariBlockHash: second.Hash, Shares: 25, PaymentAddress: "second"},
		{Shares: 75, PaymentAddress: "between"},
		{FoundBlock: true, PoolID: first.PoolID, TariBlockHash: first.Hash, Shares: 40, PaymentAddress: "first"},
		{Shares: 60, PaymentAddress: "early"},
	}
	calc := New(repo, Config{TariFeeAddress: "fee", PPLNSShareMulti: 1})
	for _, block := range []MaturedBlock{first, second} {
		if _, err := calc.RunForMaturedBlock(t.Context(), block); err != nil {
			t.Fatal(err)
		}
	}
	if !maps.Equal(repo.ledger[first.ID], map[string]int64{"first|": 16000, "early|": 24000, "fee|": 0}) ||
		!maps.Equal(repo.ledger[second.ID], map[string]int64{"second|": 10000, "between|": 30000, "fee|": 0}) {
		t.Fatalf("unexpected PPLNS windows: %+v", repo.ledger)
	}
}

func TestRXMAuxiliaryRejectsUnknownLegsAndMissingDestinations(t *testing.T) {
	for _, tt := range []struct {
		name, algo, chain, fee, donation string
	}{
		{"unsupported chain", "RXM", "OTHER", "fee", "dev"},
		{"empty chain", "RXM", "", "fee", "dev"},
		{"unsupported algorithm", "RXT", "TARI", "fee", "dev"},
		{"missing fee", "RXM", "TARI", "", "dev"},
		{"blank fee", "RXM", "TARI", "  ", "dev"},
		{"missing enabled donation", "RXM", "TARI", "fee", ""},
		{"blank enabled donation", "RXM", "TARI", "fee", "  "},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testConfig()
			cfg.TariFeeAddress, cfg.TariDonationAddress = tt.fee, tt.donation
			b := rxmAuxiliaryBlock("PPS")
			b.Algo, b.MergeMineChain = tt.algo, &tt.chain
			repo := rxmWork(b, ShareRow{FoundBlock: true, Shares: 100, PaymentAddress: "miner"})
			requireAuxiliaryRefusal(t, cfg, b, repo)
		})
	}
}

func TestRXMAuxiliarySoloDonationDestinations(t *testing.T) {
	for _, disabled := range []bool{true, false} {
		cfg := testConfig()
		cfg.TariDonationAddress = cfg.TariFeeAddress
		name := "combined fee and donation"
		if disabled {
			name = "disabled donation without address"
			cfg.DonationPercent, cfg.TariDonationAddress = 0, ""
		}
		t.Run(name, func(t *testing.T) {
			b := rxmAuxiliaryBlock("SOLO")
			b.Difficulty = 0 // No adjusted target is needed for finder-only credit.
			repo := rxmWork(b, ShareRow{FoundBlock: true, Shares: 1, PaymentAddress: "miner"})
			got, err := New(repo, cfg).RunForMaturedBlock(t.Context(), b)
			want := map[string]int64{"miner|": 39_800, cfg.TariFeeAddress + "|": 200}
			if err != nil || got.Credited != 2 || got.TotalPaid != b.Reward || !maps.Equal(repo.ledger[b.ID], want) {
				t.Fatalf("SOLO credits = %v, want %v, result=%+v err=%v", repo.ledger[b.ID], want, got, err)
			}
		})
	}
}

func TestRXMAuxiliaryRequiresFinderAtWorkHeight(t *testing.T) {
	for _, poolType := range []string{"PPS", "PPLNS", "SOLO"} {
		for _, tt := range []struct {
			name string
			rows []ShareRow
		}{
			{"missing", nil},
			{"no find", []ShareRow{{Shares: 100, PaymentAddress: "miner"}}},
			{"zero work", []ShareRow{{FoundBlock: true, PaymentAddress: "miner"}}},
			{"no payee", []ShareRow{{FoundBlock: true, Shares: 100, PaymentAddress: " "}}},
		} {
			t.Run(poolType+"/"+tt.name, func(t *testing.T) {
				b := rxmAuxiliaryBlock(poolType)
				repo := rxmWork(b, tt.rows...)
				// Even a full PPLNS window at an earlier height cannot
				// establish that this block's finder has been recorded.
				repo.sharesByKey[key("RXM", poolType, b.Height-1)] = []ShareRow{
					{FoundBlock: true, Shares: 200, PaymentAddress: "old-miner"},
				}
				requireAuxiliaryRefusal(t, testConfig(), b, repo)
			})
		}
	}
}

func TestRXMAuxiliarySoloRequiresOneFinderIdentity(t *testing.T) {
	id1, id2 := "0000000000000001", "0000000000000002"
	first := ShareRow{FoundBlock: true, Shares: 1, PaymentAddress: "miner", PaymentID: &id1}
	t.Run("same finder credited once", func(t *testing.T) {
		b := rxmAuxiliaryBlock("SOLO")
		repo := rxmWork(b, first, first)
		got, err := New(repo, testConfig()).RunForMaturedBlock(t.Context(), b)
		if err != nil || got.TotalPaid != b.Reward || repo.ledger[b.ID]["miner|"+id1] != 39_800 {
			t.Fatalf("repeated finder credits=%v result=%+v err=%v", repo.ledger[b.ID], got, err)
		}
	})
	for _, tt := range []struct {
		name, address string
		id            *string
	}{
		{"different addresses", "second", &id1},
		{"different payment IDs", "miner", &id2},
		{"missing payment ID", "miner", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := rxmAuxiliaryBlock("SOLO")
			second := ShareRow{FoundBlock: true, Shares: 1, PaymentAddress: tt.address, PaymentID: tt.id}
			repo := rxmWork(b, first, second)
			// A legacy single-row lookup would silently choose one payee.
			repo.soloByKey = map[string]ShareRow{key("RXM", "SOLO", b.Height): first}
			requireAuxiliaryRefusal(t, testConfig(), b, repo)
		})
	}
}

func TestRXMAuxiliaryConservesFeeWhenSplittingDonation(t *testing.T) {
	for _, poolType := range []string{"PPS", "PPLNS", "SOLO"} {
		t.Run(poolType, func(t *testing.T) {
			cfg := testConfig()
			cfg.PPSFeePercent, cfg.PPLNSFeePercent, cfg.SoloFeePercent = 1, 1, 1
			cfg.DonationPercent, cfg.PPLNSShareMulti = 15, 1
			b := rxmAuxiliaryBlock(poolType)
			b.Reward = 1_000
			repo := rxmWork(b, ShareRow{FoundBlock: true, Shares: b.Difficulty, PaymentAddress: "miner"})
			result, err := New(repo, cfg).RunForMaturedBlock(t.Context(), b)
			if err != nil {
				t.Fatal(err)
			}
			// Rounding 8.5 and 1.5 independently would turn the 10-unit
			// fee into 11. The split must allocate the original fee once.
			credits := repo.ledger[b.ID]
			fee, donation := credits[cfg.TariFeeAddress+"|"], credits[cfg.TariDonationAddress+"|"]
			if fee+donation != 10 || donation < 1 || donation > 2 || credits["miner|"] != 990 || result.TotalPaid != 1_000 {
				t.Fatalf("want a 10-unit fee across both destinations and 990 for the miner, got credits=%v total=%d", credits, result.TotalPaid)
			}
		})
	}
}

func TestRXMAuxiliaryRejectsMinerCollisionWithFeeDestination(t *testing.T) {
	cfg := testConfig()
	cfg.PPLNSShareMulti = 1
	for _, poolType := range []string{"PPS", "PPLNS", "SOLO"} {
		for _, address := range []string{cfg.TariFeeAddress, cfg.TariDonationAddress} {
			t.Run(poolType+"/"+address, func(t *testing.T) {
				b := rxmAuxiliaryBlock(poolType)
				// A second positive miner credit can mask a collision if the
				// calculator only checks that some miner received a payment.
				repo := rxmWork(b,
					ShareRow{FoundBlock: true, Shares: 50, PaymentAddress: address},
					ShareRow{Shares: 50, PaymentAddress: "other-miner"},
				)
				requireAuxiliaryRefusal(t, cfg, b, repo)
			})
		}
	}
	t.Run("earlier PPLNS payee", func(t *testing.T) {
		b := rxmAuxiliaryBlock("PPLNS")
		repo := rxmWork(b, ShareRow{FoundBlock: true, Shares: 50, PaymentAddress: "finder"})
		repo.sharesByKey[key("RXM", "PPLNS", b.Height-1)] = []ShareRow{
			{Shares: 50, PaymentAddress: cfg.TariFeeAddress},
		}
		requireAuxiliaryRefusal(t, cfg, b, repo)
	})
}

func TestRXMAuxiliaryDistinctPaymentIDKeepsMinerSeparateFromFees(t *testing.T) {
	cfg := testConfig()
	b := rxmAuxiliaryBlock("PPS")
	id := "0000000000000001"
	repo := rxmWork(b, ShareRow{FoundBlock: true, Shares: b.Difficulty, PaymentAddress: cfg.TariFeeAddress, PaymentID: &id})
	got, err := New(repo, cfg).RunForMaturedBlock(t.Context(), b)
	want := map[string]int64{
		cfg.TariFeeAddress + "|" + id: 39_200,
		cfg.TariFeeAddress + "|":      680,
		cfg.TariDonationAddress + "|": 120,
	}
	if err != nil || got.TotalPaid != b.Reward || !maps.Equal(repo.ledger[b.ID], want) {
		t.Fatalf("credits = %v, want %v, result=%+v err=%v", repo.ledger[b.ID], want, got, err)
	}
}

func TestRXMAuxiliaryInvalidFeesCannotClaimRewards(t *testing.T) {
	for _, mode := range []string{"PPS", "PPLNS", "SOLO"} {
		t.Run(mode, func(t *testing.T) {
			b := rxmAuxiliaryBlock(mode)
			repo := rxmWork(b, ShareRow{FoundBlock: true, Shares: 200, PaymentAddress: "miner"})
			for _, value := range []float64{-1, 101, math.NaN(), math.Inf(1), math.Inf(-1)} {
				cfg := testConfig()
				cfg.DonationPercent = value
				cfg.TariDonationAddress = ""
				requireAuxiliaryRefusal(t, cfg, b, repo)
				cfg = testConfig()
				cfg.PPSFeePercent, cfg.PPLNSFeePercent, cfg.SoloFeePercent = value, value, value
				requireAuxiliaryRefusal(t, cfg, b, repo)
			}
		})
	}
	b := rxmAuxiliaryBlock("PPLNS")
	for _, value := range []float64{-1, 0, math.Inf(1), math.NaN()} {
		cfg := testConfig()
		cfg.PPLNSShareMulti = value
		requireAuxiliaryRefusal(t, cfg, b, rxmWork(b, ShareRow{FoundBlock: true, Shares: 200, PaymentAddress: "miner"}))
	}
}

func TestRXMAuxiliaryFinderRequiresPoolAndHash(t *testing.T) {
	for _, mode := range []string{"PPS", "PPLNS", "SOLO"} {
		t.Run(mode, func(t *testing.T) {
			b := rxmAuxiliaryBlock(mode)
			for _, finder := range []ShareRow{
				{FoundBlock: true, PoolID: b.PoolID},
				{FoundBlock: true, PoolID: b.PoolID, TariBlockHash: strings.Repeat("cd", 32)},
				{FoundBlock: true, PoolID: b.PoolID + 1, TariBlockHash: b.Hash},
				{FoundBlock: false, PoolID: b.PoolID, TariBlockHash: b.Hash},
			} {
				finder.Shares = 200
				finder.PaymentAddress = "unrelated"
				repo := rxmWork(b)
				repo.sharesByKey[key(b.Algo, b.PoolType, b.Height)] = []ShareRow{finder}
				requireAuxiliaryRefusal(t, testConfig(), b, repo)
			}
		})
	}
}

func TestRXMAuxiliaryExactWorkAndLimits(t *testing.T) {
	for _, tt := range []struct {
		name, mode                   string
		shares, target, reward, want int64
	}{
		// Binary float multiplication of (9/1000)*100000 can floor to 899.
		{"exact PPS", "PPS", 9, 1000, 100000, 900},
		{"PPS variance", "PPS", 2000, 1000, 100000, 200000},
		{"PPLNS cap", "PPLNS", 2000, 1000, 100000, 100000},
		{"PPLNS exact floor", "PPLNS", 9, 1000, 100000, 900},
		{"PPLNS cap before overflow", "PPLNS", math.MaxInt64, 1, math.MaxInt64, math.MaxInt64},
		{"SOLO full integer precision", "SOLO", 1, 0, math.MaxInt64, math.MaxInt64},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := rxmAuxiliaryBlock(tt.mode)
			b.Reward, b.Difficulty = tt.reward, tt.target
			repo := rxmWork(b, ShareRow{FoundBlock: true, PaymentAddress: "miner", Shares: tt.shares})
			cfg := Config{TariFeeAddress: "fee", PPLNSShareMulti: 1}
			got, err := New(repo, cfg).RunForMaturedBlock(t.Context(), b)
			if err != nil || got.TotalPaid != tt.want || repo.ledger[b.ID]["miner|"] != tt.want {
				t.Fatalf("expected %d, got %+v, %v", tt.want, got, err)
			}
		})
	}
	cfg := Config{TariFeeAddress: "fee", PPLNSShareMulti: 1}
	b := rxmAuxiliaryBlock("PPS")
	b.Difficulty, b.Reward = 1, math.MaxInt64
	finder := ShareRow{FoundBlock: true, PaymentAddress: "miner", Shares: 1}
	// The individual credits fit. The total cannot enter the ledger.
	requireAuxiliaryRefusal(t, cfg, b, rxmWork(b, finder, ShareRow{PaymentAddress: "other", Shares: 1}))
	b.Difficulty, b.Reward = 10000, 1
	requireAuxiliaryRefusal(t, cfg, b, rxmWork(b, finder))
}

func TestRXMAuxiliaryFullFeeAndShortIDs(t *testing.T) {
	cfg := testConfig()
	cfg.PPSFeePercent = 100
	b := rxmAuxiliaryBlock("PPS")
	id1, id2 := "7", "8"
	repo := rxmWork(b, ShareRow{FoundBlock: true, PaymentAddress: "addr", PaymentID: &id1, Shares: 25},
		ShareRow{PaymentAddress: "addr", PaymentID: &id2, Shares: 75})
	got, err := New(repo, cfg).RunForMaturedBlock(t.Context(), b)
	if err != nil || got.TotalPaid != b.Reward || repo.ledger[b.ID]["tari-fee-addr|"] != 34000 || repo.ledger[b.ID]["tari-donation-addr|"] != 6000 {
		t.Fatalf("full fee: %+v, %v", got, err)
	}
	cfg.PPSFeePercent = 0
	b.ID++
	got, err = New(repo, cfg).RunForMaturedBlock(t.Context(), b)
	if err != nil || got.TotalPaid != b.Reward || repo.ledger[b.ID]["addr|7"] != 10000 || repo.ledger[b.ID]["addr|8"] != 30000 {
		t.Fatalf("short payment IDs: %+v, %v", got, err)
	}
}
