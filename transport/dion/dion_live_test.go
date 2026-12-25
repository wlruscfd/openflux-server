package dion

import (
	"bytes"
	"os"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

func TestLiveEventRelay(t *testing.T) {
	eventURL := os.Getenv("DION_LIVE_EVENT")
	if eventURL == "" {
		t.Skip("DION_LIVE_EVENT is not set")
	}
	cfg := transport.DefaultConfig()
	a := NewTransport(eventURL, cfg, true)
	b := NewTransport(eventURL, cfg, false)

	got := make(chan []byte, 8)
	b.Receive(func(p []byte) { got <- append([]byte(nil), p...) })

	if err := a.Start(); err != nil {
		t.Fatal(err)
	}
	defer a.Stop()
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	defer b.Stop()

	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) && (!a.IsConnected() || !b.IsConnected()) {
		time.Sleep(250 * time.Millisecond)
	}
	if !a.IsConnected() || !b.IsConnected() {
		t.Fatalf("not connected: a=%v b=%v", a.IsConnected(), b.IsConnected())
	}

	payload := []byte("openflux dion live test payload")
	if err := a.Send(payload); err != nil {
		t.Fatal(err)
	}
	select {
	case p := <-got:
		if !bytes.Equal(p, payload) {
			t.Fatalf("payload = %q, want %q", p, payload)
		}
	case <-time.After(45 * time.Second):
		t.Fatal("the second endpoint received nothing")
	}
}
