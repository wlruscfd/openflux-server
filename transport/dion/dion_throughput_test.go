package dion

import (
	"crypto/rand"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

func TestLiveEventThroughput(t *testing.T) {
	eventURL := os.Getenv("DION_LIVE_EVENT")
	if eventURL == "" {
		t.Skip("DION_LIVE_EVENT is not set")
	}
	count := envInt("DION_LIVE_PACKETS", 40)
	size := envInt("DION_LIVE_PACKET_BYTES", 1024)

	cfg := transport.DefaultConfig()
	a := NewTransport(eventURL, cfg, true)
	b := NewTransport(eventURL, cfg, false)

	var mu sync.Mutex
	received := 0
	bytes := 0
	b.Receive(func(p []byte) {
		mu.Lock()
		received++
		bytes += len(p)
		mu.Unlock()
	})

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

	payload := make([]byte, size)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}

	if settle := envInt("DION_LIVE_SETTLE_MS", 0); settle > 0 {
		time.Sleep(time.Duration(settle) * time.Millisecond)
	}

	start := time.Now()
	sent := 0
	for i := 0; i < count; i++ {
		if err := a.Send(payload); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		sent++
	}
	waitBy := time.Now().Add(90 * time.Second)
	for time.Now().Before(waitBy) {
		mu.Lock()
		got := received
		mu.Unlock()
		if got >= sent {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	elapsed := time.Since(start)
	mu.Lock()
	got, gotBytes := received, bytes
	mu.Unlock()
	t.Logf("sent=%d received=%d elapsed=%s packets/s=%.2f KB/s=%.1f",
		sent, got, elapsed.Round(time.Millisecond),
		float64(got)/elapsed.Seconds(), float64(gotBytes)/elapsed.Seconds()/1024)
	if got == 0 {
		t.Fatal("nothing was received")
	}
}
