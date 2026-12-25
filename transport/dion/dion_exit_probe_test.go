package dion

import (
	"os"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

func TestLiveExitProbe(t *testing.T) {
	eventURL := os.Getenv("DION_LIVE_EVENT")
	if eventURL == "" {
		t.Skip("DION_LIVE_EVENT is not set")
	}
	utils.EnableDebug()
	cfg := transport.DefaultConfig()
	exit := NewTransport(eventURL, cfg, true)
	received := 0
	exit.Receive(func([]byte) { received++ })
	if err := exit.Start(); err != nil {
		t.Fatal(err)
	}
	defer exit.Stop()
	deadline := time.Now().Add(120 * time.Second)
	for time.Now().Before(deadline) {
		sess := exit.session.Load()
		var link *dcLink
		if sess != nil {
			link = sess.link
		}
		if link != nil {
			link.mu.Lock()
			state := link.pc.ConnectionState()
			ice := link.pc.ICEConnectionState()
			opened := link.opened
			peer := link.peerTag
			link.mu.Unlock()
			t.Logf("link pc=%s ice=%s open=%v peer=%s received=%d", state, ice, opened, peer, received)
		} else {
			t.Logf("no link yet received=%d", received)
		}
		time.Sleep(3 * time.Second)
	}
}
