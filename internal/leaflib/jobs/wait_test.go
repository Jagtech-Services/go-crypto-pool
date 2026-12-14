// Copyright and license: see repository LICENSE (MIT).
package jobs

import (
	"context"
	"errors"
	"testing"
	"time"

	poolpb "github.com/Jagtech-Services/go-crypto-pool/internal/proto"
)

func TestWaitingForWorkHonorsCancellation(t *testing.T) {
	for _, tc := range []struct {
		name string
		algo poolpb.Algo
		key  string
	}{
		{"same session", poolpb.Algo_ALGO_SHA3X, "first"},
		{"shared daemon template", poolpb.Algo_ALGO_RXM, "second"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			node := &changingTipNode{fakeNodeClient: &fakeNodeClient{height: 11}}
			node.afterFetch = func(*Job) { close(entered); <-release }
			jm := NewJobManager(JobManagerConfig{Node: node, Algo: tc.algo})
			completed := make(chan error, 1)
			go func() { _, err := jm.JobForSession(t.Context(), "first"); completed <- err }()
			<-entered
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
			defer cancel()
			waiting := make(chan error, 1)
			go func() { _, err := jm.JobForSession(ctx, tc.key); waiting <- err }()
			select {
			case err := <-waiting:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("waiter got %v", err)
				}
			case <-time.After(time.Second):
				t.Error("canceled request was waiting for somebody else's daemon call")
			}
			close(release)
			if err := <-completed; err != nil {
				t.Fatal(err)
			}
			if _, ok := jm.fetching.Load("first"); ok {
				t.Error("completed job retained its fetch entry")
			}
			if _, ok := jm.fetching.Load(tc.key); ok {
				t.Error("canceled waiter retained its fetch entry")
			}
			if node.templateCalls.Load() != 1 {
				t.Fatal("cancellation spawned another fetch")
			}
		})
	}
}
