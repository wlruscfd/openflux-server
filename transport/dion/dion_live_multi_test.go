package dion

import (
	"bytes"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

type liveEndpoint struct {
	name string
	tr   *Transport
	mu   sync.Mutex
	got  [][]byte
}

func newLiveEndpoint(name, eventURL string, isExit bool) *liveEndpoint {
	e := &liveEndpoint{name: name, tr: NewTransport(eventURL, transport.DefaultConfig(), isExit)}
	e.tr.Receive(func(p []byte) {
		e.mu.Lock()
		e.got = append(e.got, bytes.Clone(p))
		e.mu.Unlock()
	})
	return e
}

func (e *liveEndpoint) clear() {
	e.mu.Lock()
	e.got = nil
	e.mu.Unlock()
}

func (e *liveEndpoint) saw(payload []byte, limit time.Duration) bool {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		e.mu.Lock()
		for _, p := range e.got {
			if bytes.Equal(p, payload) {
				e.mu.Unlock()
				return true
			}
		}
		e.mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}
	return false
}

func TestLiveCompetingExitsAndReconnect(t *testing.T) {
	eventURL := os.Getenv("DION_LIVE_EVENT")
	if eventURL == "" {
		t.Skip("DION_LIVE_EVENT is not set")
	}
	utils.EnableDebug()
	exitA := newLiveEndpoint("exitA", eventURL, true)
	exitB := newLiveEndpoint("exitB", eventURL, true)
	client := newLiveEndpoint("client", eventURL, false)
	for _, e := range []*liveEndpoint{exitA, exitB, client} {
		if err := e.tr.Start(); err != nil {
			t.Fatal(err)
		}
	}
	defer exitA.tr.Stop()
	defer exitB.tr.Stop()
	defer client.tr.Stop()

	waitFor(t, 90*time.Second, "client connected", func() bool { return client.tr.IsConnected() })
	waitFor(t, 30*time.Second, "one exit connected", func() bool {
		return exitA.tr.IsConnected() || exitB.tr.IsConnected()
	})
	time.Sleep(4 * time.Second)
	a, b := exitA.tr.IsConnected(), exitB.tr.IsConnected()
	if a == b {
		t.Fatalf("connected exits: A=%v B=%v, want exactly one", a, b)
	}
	chosen, other := exitA, exitB
	if b {
		chosen, other = exitB, exitA
	}
	t.Logf("chosen exit %s (A=%v B=%v)", chosen.name, a, b)

	toExit := []byte("openflux-live-to-exit")
	chosen.clear()
	if err := client.tr.Send(toExit); err != nil {
		t.Fatal(err)
	}
	if !chosen.saw(toExit, 10*time.Second) {
		t.Fatal("exit did not receive payload")
	}
	toClient := []byte("openflux-live-to-client")
	client.clear()
	if err := chosen.tr.Send(toClient); err != nil {
		t.Fatal(err)
	}
	if !client.saw(toClient, 10*time.Second) {
		t.Fatal("client did not receive payload")
	}

	chosen.tr.Stop()
	waitFor(t, 120*time.Second, "client reconnected to remaining exit", func() bool {
		return client.tr.IsConnected() && other.tr.IsConnected()
	})
	again := []byte("openflux-live-reconnect")
	other.clear()
	if err := client.tr.Send(again); err != nil {
		t.Fatal(err)
	}
	if !other.saw(again, 10*time.Second) {
		t.Fatal("remaining exit did not receive payload after reconnect")
	}
	reply := []byte("openflux-live-reconnect-back")
	client.clear()
	if err := other.tr.Send(reply); err != nil {
		t.Fatal(err)
	}
	if !client.saw(reply, 10*time.Second) {
		t.Fatal("client did not receive payload after reconnect")
	}
}
