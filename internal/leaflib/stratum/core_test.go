// Copyright and license: see repository LICENSE (MIT).
package stratum

import (
	"context"
	"errors"
	"io"
	"log"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
)

type testJob struct {
	id         string
	difficulty uint64
}

func (j *testJob) DeliveryKey() (string, uint64) { return j.id, j.difficulty }
func (j *testJob) IssuedAt() time.Time           { return time.Now() }

func TestDeliveryOrderingAndPacing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var session SessionCore[*testJob]
		var server ServerCore
		session.Init(nil, "session", 100, 8, leaflib.InvalidShareGuardConfig{})
		server.SetMinUnsolicitedPushInterval(time.Minute)
		pending := make(chan struct{})
		fetches := 0
		session.Bind(Hooks[*testJob]{
			MinUnsolicitedPushInterval: server.MinUnsolicitedPushInterval,
			JobFor: func(ctx context.Context, diff uint64) (*testJob, error) {
				fetches++
				if fetches == 1 {
					<-pending
					return &testJob{"old", diff}, nil
				}
				return &testJob{"new", diff}, nil
			},
		})
		var deliveries []string
		send := func(job *testJob) { session.RecordJob(job); deliveries = append(deliveries, job.id) }
		deliver := func(kind Delivery, want bool) {
			sent, err := session.DeliverJob(t.Context(), kind, send)
			if err != nil || sent != want {
				t.Errorf("delivery %d: sent %v, error %v", kind, sent, err)
			}
		}
		go deliver(DeliverRequested, true)
		synctest.Wait()
		if session.PushMu.TryLock() {
			session.PushMu.Unlock()
			close(pending)
			t.Fatal("template fetch did not own the session delivery lock")
		}
		go deliver(DeliverTemplateChange, true)
		if fetches != 1 || len(deliveries) != 0 {
			t.Fatal("a later push overtook an outstanding request")
		}
		close(pending)
		synctest.Wait()
		if !slices.Equal(deliveries, []string{"old", "new"}) {
			t.Fatalf("delivery order %v", deliveries)
		}
		deliver(DeliverTemplateChange, false)
		if fetches != 2 {
			t.Fatal("a throttled refresh called the job source")
		}
		deliver(DeliverNewHeight, false) // bypass the interval, suppress the duplicate
		deliver(DeliverRequested, true)
		if fetches != 4 {
			t.Fatal("a new height or a miner request was throttled")
		}
		session.CurrentDifficulty.Store(200)
		deliver(DeliverNewHeight, true)
		if session.LastDeliveredDifficulty.Load() != 200 {
			t.Fatal("new difficulty not delivered")
		}
		time.Sleep(time.Minute)
		deliver(DeliverTemplateChange, false)
		if fetches != 6 {
			t.Fatal("the throttle did not expire at the boundary")
		}
	})
}

func TestFailedRestampRetainsDifficulty(t *testing.T) {
	var session SessionCore[*testJob]
	var server ServerCore
	session.Init(nil, "session", 1000, 8, leaflib.InvalidShareGuardConfig{})
	session.ConnectedAt = time.Now().Add(-5 * time.Minute)
	session.RecordJob(&testJob{"current", 1000})
	called := false
	session.Bind(Hooks[*testJob]{
		Logger: log.New(io.Discard, "", 0), Vardiff: leaflib.DefaultVardiffConfig,
		MinUnsolicitedPushInterval: server.MinUnsolicitedPushInterval,
		Restamp:                    func(diff uint64) (*testJob, error) { called = true; return nil, errors.New("template unavailable") },
	})
	session.MaybeRetarget()
	if !called || session.CurrentDifficulty.Load() != 1000 || !session.AlreadyDelivered(&testJob{"current", 1000}) || session.LastUnsolicitedPushUnixNano.Load() != 0 {
		t.Fatal("failed restamp changed the session's work or timing")
	}
}

func TestPublicWorkerName(t *testing.T) {
	for _, tc := range []struct{ pass, rig, suffix, want string }{
		{"x", "", "suffix", "suffix"}, {"", "", "", "x"}, {"a:b", "", "suffix", "a:b"}, {"pass", "rig", "suffix", "rig"},
	} {
		got := WorkerName(LoginRequest{Pass: tc.pass, RigID: tc.rig}, LoginFields{Identifier: tc.suffix})
		if got != tc.want {
			t.Errorf("worker %q, want %q", got, tc.want)
		}
	}
}
