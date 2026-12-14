package unlocker

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/chain"
	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// strp is a tiny *string helper for building Block.MergeMineChain
// test fixtures inline.
func strp(s string) *string { return &s }

type receiptCall struct {
	height, reward int64
	outputs        [][]byte
}

type fakeReceipt struct {
	calls     []receiptCall
	confirmed bool
	err       error
}

func (r *fakeReceipt) ConfirmCoinbase(_ context.Context, height, reward int64, outputs [][]byte) (bool, error) {
	r.calls = append(r.calls, receiptCall{height, reward, outputs})
	return r.confirmed, r.err
}

func auxiliaryInputs() (Block, chain.VerifyResult) {
	stale := int64(999)
	b := Block{
		ID: 2, Algo: "RXM", Network: "MAINNET", Hash: "tarihash", Height: 500, MergeMineChain: strp("TARI"),
		PoolType: "PPLNS", Difficulty: 7000, Value: &stale, InsertedAt: time.Now().Add(-2 * time.Hour),
	}
	proof := chain.VerifyResult{
		Found: true, Confirmations: 100, Reward: 222, ChainHeight: 800, TargetDifficulty: 1400,
		CanonicalOutputs: [][]byte{bytes.Repeat([]byte{42}, 32)},
	}
	return b, proof
}

func auxiliaryConfig(b Block, proof chain.VerifyResult, receipt CoinbaseVerifier, trigger PayoutTrigger) Config {
	tari := &fakeVerifier{results: map[string]chain.VerifyResult{b.Hash: proof}}
	return Config{
		Coins:                   map[string]CoinConfig{"RXM": {}}, // poll the auxiliary leg even with no Monero daemon
		MergeMineChainVerifiers: map[string]CoinConfig{"TARI": {Verifier: tari, MaturityDepth: 100}},
		StuckTimeout:            time.Hour,
		AuxiliaryReceipt:        receipt,
		PayoutTrigger:           trigger,
		Logf:                    func(string, ...any) {},
	}
}

func TestRunOnce_MergeMineChain_RoutesToItsOwnVerifier(t *testing.T) {
	aux, proof := auxiliaryInputs()
	primary := aux
	primary.ID, primary.Hash, primary.MergeMineChain = 1, "monerohash", nil
	repo := &fakeRepo{pending: map[string][]Block{"RXM": {primary, aux}}}
	receipt, trigger := &fakeReceipt{confirmed: true}, &fakePayoutTrigger{}
	cfg := auxiliaryConfig(aux, proof, receipt, trigger)
	monero := chain.VerifyResult{Found: true, Confirmations: 10, Reward: 111}
	cfg.Coins["RXM"] = CoinConfig{Verifier: &fakeVerifier{results: map[string]chain.VerifyResult{primary.Hash: monero}}, MaturityDepth: 10}

	if got := New(repo, cfg).RunOnce(t.Context()); got != (PassResult{Checked: 2, Matured: 2}) {
		t.Fatalf("expected both legs to mature, got %+v", got)
	}
	if want := []receiptCall{{800, 222, proof.CanonicalOutputs}}; !reflect.DeepEqual(receipt.calls, want) {
		t.Fatalf("wallet calls = %+v, want %+v", receipt.calls, want)
	}
	// Both legs select shares at RXM height 500. Only the auxiliary
	// leg takes its payout target from the Tari block at height 800.
	primary.Value, aux.Value, aux.Difficulty = &monero.Reward, &proof.Reward, proof.TargetDifficulty
	if want := []Block{primary, aux}; !reflect.DeepEqual(trigger.calls, want) {
		t.Fatalf("payouts = %+v, want %+v", trigger.calls, want)
	}
	if want := []statusCall{{1, true, true}, {2, true, true}}; !reflect.DeepEqual(repo.statusCalls, want) {
		t.Fatalf("status writes = %+v, want %+v", repo.statusCalls, want)
	}
}

func TestRunOnce_MergeMineChain_UnconfiguredChainLeftPending(t *testing.T) {
	b, proof := auxiliaryInputs()
	repo := &fakeRepo{pending: map[string][]Block{"RXM": {b}}}
	receipt, trigger := &fakeReceipt{confirmed: true}, &fakePayoutTrigger{}
	cfg := auxiliaryConfig(b, proof, receipt, trigger)
	// A primary verifier that would accept this hash cannot substitute
	// for a missing Tari verifier.
	cfg.Coins["RXM"] = cfg.MergeMineChainVerifiers["TARI"]
	cfg.MergeMineChainVerifiers = nil
	if got := New(repo, cfg).RunOnce(t.Context()); got != (PassResult{Checked: 1, Pending: 1}) {
		t.Fatalf("unconfigured Tari pass = %+v", got)
	}
	if len(repo.statusCalls) != 0 || len(trigger.calls) != 0 || len(receipt.calls) != 0 {
		t.Fatalf("receipt calls=%v, payouts=%v, status=%v", receipt.calls, trigger.calls, repo.statusCalls)
	}
}

func TestRunOnce_MergeMineChain_OrphanedIndependently(t *testing.T) {
	aux, proof := auxiliaryInputs()
	proof.Orphaned = true
	primary := aux
	primary.ID, primary.Hash, primary.MergeMineChain = 1, "monerohash", nil
	repo := &fakeRepo{pending: map[string][]Block{"RXM": {primary, aux}}}
	receipt, trigger := &fakeReceipt{confirmed: true}, &fakePayoutTrigger{}
	cfg := auxiliaryConfig(aux, proof, receipt, trigger)
	monero := chain.VerifyResult{Found: true, Confirmations: 10, Reward: 111}
	cfg.Coins["RXM"] = CoinConfig{Verifier: &fakeVerifier{results: map[string]chain.VerifyResult{primary.Hash: monero}}, MaturityDepth: 10}
	if got := New(repo, cfg).RunOnce(t.Context()); got != (PassResult{Checked: 2, Matured: 1, Orphaned: 1}) {
		t.Fatalf("orphaned Tari pass = %+v", got)
	}
	if len(receipt.calls) != 0 || len(trigger.calls) != 1 || trigger.calls[0].ID != primary.ID ||
		!reflect.DeepEqual(repo.statusCalls, []statusCall{{1, true, true}, {2, false, true}}) {
		t.Fatalf("receipt calls=%v, payouts=%v, status=%v", receipt.calls, trigger.calls, repo.statusCalls)
	}
}

func TestRunOnce_MergeMineChain_RequiresPaymentEvidence(t *testing.T) {
	type scenario struct {
		block                  Block
		proof                  chain.VerifyResult
		receipt                fakeReceipt
		noWallet, noCalculator bool
	}
	wait := PassResult{Checked: 1, Pending: 1}
	failed := PassResult{Checked: 1, Errors: 1}
	mature := PassResult{Checked: 1, Matured: 1}
	for _, tc := range []struct {
		name              string
		change            func(*scenario)
		want              PassResult
		receipts, payouts int
	}{
		{"no wallet", func(s *scenario) { s.noWallet = true }, wait, 0, 0},
		{"no calculator", func(s *scenario) { s.noCalculator = true }, wait, 0, 0},
		{"unconfirmed receipt", func(s *scenario) { s.receipt.confirmed = false }, wait, 1, 0},
		{"receipt error overrides confirmation", func(s *scenario) { s.receipt.err = errors.New("wallet offline") }, failed, 1, 0},
		{"missing header beyond timeout", func(s *scenario) { s.proof = chain.VerifyResult{} }, wait, 0, 0},
		{"syncing node", func(s *scenario) { s.proof.NodeBehind = true }, wait, 0, 0},
		{"one confirmation short", func(s *scenario) { s.proof.Confirmations-- }, wait, 0, 0},
		{"missing height", func(s *scenario) { s.proof.ChainHeight = 0 }, failed, 0, 0},
		{"negative height", func(s *scenario) { s.proof.ChainHeight = -1 }, failed, 0, 0},
		{"missing reward", func(s *scenario) { s.proof.Reward = 0 }, failed, 0, 0},
		{"negative reward", func(s *scenario) { s.proof.Reward = -1 }, failed, 0, 0},
		{"missing outputs", func(s *scenario) { s.proof.CanonicalOutputs = nil }, failed, 0, 0},
		{"unknown marker", func(s *scenario) { s.block.MergeMineChain = strp("OTHER") }, wait, 0, 0},
		{"non-RXM marker", func(s *scenario) { s.block.Algo = "RXT" }, wait, 0, 0},
		{"PPS needs target", func(s *scenario) { s.block.PoolType, s.proof.TargetDifficulty = "PPS", 0 }, failed, 0, 0},
		{"PPLNS needs target", func(s *scenario) { s.proof.TargetDifficulty = 0 }, failed, 0, 0},
		{"SOLO ignores missing target", func(s *scenario) { s.block.PoolType, s.proof.TargetDifficulty = "SOLO", 0 }, mature, 1, 1},
		{"already paid", func(s *scenario) { s.block.PayoutFinal, s.proof.CanonicalOutputs = true, nil }, mature, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s scenario
			s.block, s.proof = auxiliaryInputs()
			s.receipt.confirmed = true
			tc.change(&s)
			trigger := &fakePayoutTrigger{}
			cfg := auxiliaryConfig(s.block, s.proof, &s.receipt, trigger)
			if s.noWallet {
				cfg.AuxiliaryReceipt = nil
			}
			if s.noCalculator {
				cfg.PayoutTrigger = nil
			}
			// Even a verifier willing to accept this hash cannot authorize
			// a fallback from an unsupported marker or algorithm.
			cfg.Coins[s.block.Algo] = cfg.MergeMineChainVerifiers["TARI"]
			cfg.MergeMineChainVerifiers["OTHER"] = cfg.MergeMineChainVerifiers["TARI"]
			repo := &fakeRepo{pending: map[string][]Block{s.block.Algo: {s.block}}}
			if got := New(repo, cfg).RunOnce(t.Context()); got != tc.want {
				t.Fatalf("pass = %+v, want %+v", got, tc.want)
			}
			if len(s.receipt.calls) != tc.receipts || len(trigger.calls) != tc.payouts || len(repo.statusCalls) != tc.want.Matured {
				t.Fatalf("receipt calls=%v, payouts=%v, status=%v", s.receipt.calls, trigger.calls, repo.statusCalls)
			}
			if tc.payouts > 0 && trigger.calls[0].Difficulty != s.proof.TargetDifficulty {
				t.Fatalf("unexpected fallback to RXM difficulty %d", trigger.calls[0].Difficulty)
			}
		})
	}
}

func TestRunOnce_MergeMineChain_TariOnlyLeavesPrimaryPending(t *testing.T) {
	aux, proof := auxiliaryInputs()
	primary := aux
	primary.ID, primary.Hash, primary.MergeMineChain = 1, "monerohash", nil
	repo := &fakeRepo{pending: map[string][]Block{"RXM": {primary, aux}}}
	receipt, trigger := &fakeReceipt{confirmed: true}, &fakePayoutTrigger{}
	cfg := auxiliaryConfig(aux, proof, receipt, trigger)
	if got := New(repo, cfg).RunOnce(t.Context()); got != (PassResult{Checked: 2, Matured: 1, Pending: 1}) {
		t.Fatalf("Tari-only pass = %+v", got)
	}
	if len(receipt.calls) != 1 || len(trigger.calls) != 1 || trigger.calls[0].ID != aux.ID ||
		!reflect.DeepEqual(repo.statusCalls, []statusCall{{aux.ID, true, true}}) {
		t.Fatalf("receipt calls=%v, payouts=%v, status=%v", receipt.calls, trigger.calls, repo.statusCalls)
	}
}

func TestRunOnce_MergeMineChain_PayoutRetry(t *testing.T) {
	b, proof := auxiliaryInputs()
	repo := &fakeRepo{pending: map[string][]Block{"RXM": {b}}}
	receipt := &fakeReceipt{confirmed: true}
	trigger := &fakePayoutTrigger{err: errors.New("shares unavailable")}
	cfg := auxiliaryConfig(b, proof, receipt, trigger)
	cfg.Metrics = metrics.New("test")
	pending := cfg.Metrics.UnlockerPendingBlocks.WithLabelValues(b.Algo, b.Network)
	age := cfg.Metrics.UnlockerPendingBlockOldestAgeSeconds.WithLabelValues(b.Algo, b.Network)
	failures := cfg.Metrics.UnlockerBlocksTotal.WithLabelValues(b.Algo, metrics.UnlockerOutcomePayoutFailed)
	u := New(repo, cfg)
	if got := u.RunOnce(t.Context()); got != (PassResult{Checked: 1, PayoutRetries: 1}) {
		t.Fatalf("failed payout pass = %+v", got)
	}
	if len(repo.statusCalls) != 0 || testutil.ToFloat64(pending) != 1 || testutil.ToFloat64(failures) != 1 {
		t.Fatalf("failed payout status=%v, pending=%v, failures=%v", repo.statusCalls, testutil.ToFloat64(pending), testutil.ToFloat64(failures))
	}
	if testutil.ToFloat64(age) < 3600 {
		t.Fatalf("missing retry age: %v", testutil.ToFloat64(age))
	}
	trigger.err = nil
	if got := u.RunOnce(t.Context()); got != (PassResult{Checked: 1, Matured: 1}) {
		t.Fatalf("recovered payout pass = %+v", got)
	}
	if testutil.ToFloat64(age) != 0 {
		t.Fatalf("stale retry age: %v", testutil.ToFloat64(age))
	}
	if len(receipt.calls) != 2 || len(trigger.calls) != 2 || trigger.calls[0].ID != b.ID || !reflect.DeepEqual(trigger.calls[0], trigger.calls[1]) {
		t.Fatalf("unexpected retry receipt calls=%v, payouts=%v", receipt.calls, trigger.calls)
	}
	if !reflect.DeepEqual(repo.statusCalls, []statusCall{{b.ID, true, true}}) || testutil.ToFloat64(pending) != 0 || testutil.ToFloat64(failures) != 1 {
		t.Fatalf("retry status=%v, pending=%v, failures=%v", repo.statusCalls, testutil.ToFloat64(pending), testutil.ToFloat64(failures))
	}
}
