// Copyright and license: see repository LICENSE (MIT).
package proxy

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-crypto-pool/internal/leaflib"
)

func TestUpstreamCloseDuringLoginStaysDisconnected(t *testing.T) {
	host, port := newKeepaliveRecordingPoolServer(t).addr()
	client := NewUpstreamClient(UpstreamConfig{Host: host, Port: port, Login: "test"}, log.New(io.Discard, "", 0))
	defer client.Close()
	// Login publishes the initial job before handing off to the
	// heartbeat. Close precisely in that window.
	client.Subscribe(func(*WorkerTemplate) { client.Close() })
	if err := client.Connect(t.Context()); !errors.Is(err, net.ErrClosed) || client.Connected() {
		t.Fatalf("login revived a closed client: err=%v connected=%v", err, client.Connected())
	}
}

func TestUpstreamClosedClientCannotRegisterConnection(t *testing.T) {
	host, port := newKeepaliveRecordingPoolServer(t).addr()
	client := NewUpstreamClient(UpstreamConfig{Host: host, Port: port, Login: "test"}, log.New(io.Discard, "", 0))
	client.Close()
	err := client.Connect(t.Context())
	client.cmMu.Lock()
	defer client.cmMu.Unlock()
	if !errors.Is(err, net.ErrClosed) || client.mc != nil || client.cm != nil {
		t.Fatalf("closed client registered a new generation: err=%v mc=%p cm=%p", err, client.mc, client.cm)
	}
}

func TestUpstreamEOFWhileApplyingLoginStillReconnects(t *testing.T) {
	// This pool replies to login and immediately closes its socket.
	host, port := newFakePoolServer(t).addr()
	client := NewUpstreamClient(UpstreamConfig{Host: host, Port: port, Login: "test"}, log.New(io.Discard, "", 0))
	defer client.Close()
	client.Subscribe(func(*WorkerTemplate) {
		// Force readLoop to observe EOF before login returns.
		client.cmMu.Lock()
		mc := client.mc
		client.cmMu.Unlock()
		select {
		case <-mc.Context().Done():
		case <-time.After(5 * time.Second):
			t.Error("generation was not released while processing the login reply")
		}
	})
	if err := client.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for client.ReconnectCount() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("lost reconnect when EOF arrived during login")
		}
		time.Sleep(time.Millisecond)
	}
}

// Hold back each new login reply until we have checked the previous
// generation. Cleanup must not depend on the next login succeeding.
func TestUpstreamReleasesEachGenerationBeforeLogin(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client := NewUpstreamClient(UpstreamConfig{
		Host: "127.0.0.1", Port: listener.Addr().(*net.TCPAddr).Port,
		Login: "test", DialTimeout: 5 * time.Second, RequestTimeout: 5 * time.Second,
	}, log.New(io.Discard, "", 0))
	defer client.Close()
	connected := make(chan error, 1)
	go func() { connected <- client.Connect(t.Context()) }()

	var previous *leaflib.ManagedConnection
	var manager *leaflib.ConnectionManager
	const generations = 5
	for generation := range generations {
		deadline := time.Now().Add(5 * time.Second)
		listener.SetDeadline(deadline)
		peer, err := listener.AcceptTCP()
		if err != nil {
			t.Fatalf("generation %d: %v", generation, err)
		}
		t.Cleanup(func() { peer.Close() })
		peer.SetDeadline(deadline)
		var login fakeLoginRequest
		if err := json.NewDecoder(peer).Decode(&login); err != nil || login.Method != "login" {
			t.Fatalf("generation %d: login = %+v, %v", generation, login, err)
		}
		if previous != nil && (!previous.IsClosed() || previous.Context().Err() == nil || manager.Count() != 0) {
			t.Fatalf("generation %d still active during next login", generation-1)
		}

		client.cmMu.Lock()
		previous, manager = client.mc, client.cm
		client.cmMu.Unlock()
		if previous == nil || manager == nil || manager.Count() != 1 {
			t.Fatalf("generation %d not registered", generation)
		}
		reply := UpstreamLoginResult{
			ID: "test", Status: "OK",
			Job: UpstreamJobPayload{
				JobID: fmt.Sprint(generation), TargetDiff: 1000,
				Blob: strings.Repeat("00", 76), SeedHash: strings.Repeat("00", 32),
			},
		}
		if err := json.NewEncoder(peer).Encode(map[string]any{"id": login.ID, "jsonrpc": "2.0", "result": reply}); err != nil {
			t.Fatal(err)
		}
		if generation == 0 {
			if err := <-connected; err != nil {
				t.Fatal(err)
			}
		}
		for !client.Connected() || client.ReconnectCount() != uint64(generation) {
			if time.Now().After(deadline) {
				t.Fatalf("generation %d login never completed", generation)
			}
			time.Sleep(time.Millisecond)
		}
		if generation == generations-1 {
			if err := client.Close(); err != nil {
				t.Fatal(err)
			}
			if !previous.IsClosed() || manager.Count() != 0 || client.Connected() {
				t.Fatal("last generation still registered after Close")
			}
		}
		peer.Close()
	}
}
