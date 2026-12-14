package db_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/Jagtech-Services/go-crypto-pool/internal/backend/db"
)

func TestIntegrationRXMMinerBalancesAndForcePayoutCurrency(t *testing.T) {
	_, repo, ctx := freshSchema(t)
	const address = "synthetic-miner"
	sharedID, otherID := "shared", "other"
	for _, row := range []struct {
		ticker string
		id     *string
		amount int64
	}{
		{"XMR", nil, 11}, {"XTM", nil, 22},
		{"XMR", &sharedID, 33}, {"XTM", &sharedID, 44},
		{"XMR", &otherID, 55},
	} {
		if err := repo.CreditBalance(ctx, "RXM", "TESTNET", row.ticker, address, row.id, row.amount); err != nil {
			t.Fatal(err)
		}
	}

	balances, err := repo.MinerBalances(ctx, address, "RXM", "TESTNET", &sharedID)
	if err != nil {
		t.Fatal(err)
	}
	if len(balances) != 2 || balances[0].Currency != "XMR" || balances[0].PendingBalance != 33 ||
		balances[1].Currency != "XTM" || balances[1].PendingBalance != 44 {
		t.Fatalf("expected separate labeled balances for shared ID, got %+v", balances)
	}

	// A positive balance for another currency must not satisfy the request.
	if err := repo.SetForcePayout(ctx, "RXM", "TESTNET", "XTM", address, &otherID); !errors.Is(err, db.ErrBalanceNotFound) {
		t.Fatalf("force absent XTM balance: expected ErrBalanceNotFound, got %v", err)
	}
	if err := repo.SetForcePayout(ctx, "RXM", "TESTNET", "XTM", address, &sharedID); err != nil {
		t.Fatal(err)
	}
	if err := repo.SetForcePayout(ctx, "RXM", "TESTNET", "XMR", address, nil); err != nil {
		t.Fatal(err)
	}

	// Every balance is below the threshold. Only the two requested rows
	// should qualify, each on its own currency's disbursement cycle.
	for ticker, want := range map[string]int64{"XMR": 11, "XTM": 44} {
		got, err := repo.PayableBalances(ctx, "RXM", "TESTNET", ticker, 100)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 || !got[0].ForcePayout || got[0].PendingBalance != want {
			t.Fatalf("%s: want one forced balance of %d, got %+v", ticker, want, got)
		}
	}
}

func TestIntegrationRXMListPayoutsCurrencyAndPaymentID(t *testing.T) {
	_, repo, ctx := freshSchema(t)
	address, a, b, empty := "synthetic-miner", "id-a", "id-b", ""
	// Simulate completed batches through the repository. The next batch
	// can reuse an address and ID because all prior credits were debited.
	sent := func(ticker, payee string, ids ...*string) int64 {
		t.Helper()
		for _, id := range ids {
			if err := repo.CreditBalance(ctx, "RXM", "TESTNET", ticker, payee, id, 10); err != nil {
				t.Fatal(err)
			}
		}
		rows, err := repo.PayableBalances(ctx, "RXM", "TESTNET", ticker, 1)
		if err != nil || len(rows) != len(ids) {
			t.Fatalf("preparing %s: got %+v, err=%v", ticker, rows, err)
		}
		entries := make([]db.DisburseEntry, len(rows))
		for i, row := range rows {
			entries[i] = db.DisburseEntry{BalanceID: row.ID, Amount: row.PendingBalance}
		}
		id, err := repo.RecordPendingPayout(ctx, "RXM", "TESTNET", ticker, entries, int64(len(rows))*10)
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.CompletePayoutSent(ctx, id, entries, fmt.Sprintf("synthetic-tx-%d", id), 0); err != nil {
			t.Fatal(err)
		}
		return id
	}
	xmrBatch := sent("XMR", address, nil, &a)
	xtmA := sent("XTM", address, &a)
	xmrB := sent("XMR", address, &b)
	xmrOther := sent("XMR", "different-miner", &a)
	xtmB := sent("XTM", address, &b)
	xmrA := sent("XMR", address, &a)

	for _, tc := range []struct {
		name, ticker    string
		addr, paymentID *string
		limit, offset   int
		wantTotal       int64
		wantIDs         []int64
	}{
		{"pool", "XMR", nil, nil, 10, 0, 4, []int64{xmrA, xmrOther, xmrB, xmrBatch}},
		{"pool second page", "XTM", nil, nil, 1, 1, 2, []int64{xtmA}},
		{"address all IDs", "XMR", &address, nil, 10, 0, 3, []int64{xmrA, xmrB, xmrBatch}},
		{"address first page", "XTM", &address, nil, 1, 0, 2, []int64{xtmB}},
		{"exact ID second page", "XMR", &address, &a, 1, 1, 2, []int64{xmrBatch}},
		{"exact ID past end", "XMR", &address, &a, 1, 2, 2, nil},
		{"exact ID other currency", "XTM", &address, &a, 10, 0, 1, []int64{xtmA}},
		{"empty ID", "XMR", &address, &empty, 10, 0, 1, []int64{xmrBatch}},
		{"missing ID", "XTM", &address, &empty, 10, 0, 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, total, err := repo.ListPayouts(ctx, "RXM", "TESTNET", tc.ticker, tc.addr, tc.paymentID, tc.limit, tc.offset)
			if err != nil {
				t.Fatal(err)
			}
			if total != tc.wantTotal || len(rows) != len(tc.wantIDs) {
				t.Fatalf("want total %d and page IDs %v, got total %d and rows %+v", tc.wantTotal, tc.wantIDs, total, rows)
			}
			for i, row := range rows {
				if row.Currency != tc.ticker || row.ID != tc.wantIDs[i] || row.Status != "SENT" {
					t.Errorf("row %d: want SENT %s payout %d, got %+v", i, tc.ticker, tc.wantIDs[i], row)
				}
			}
		})
	}
}
