package yandex

import (
	"bytes"
	"crypto/rand"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

func TestTelemostLiveRecovery(t *testing.T) {
	room := os.Getenv("OPENFLUX_TEST_TELEMOST_ROOM")
	if room == "" {
		t.Skip("set OPENFLUX_TEST_TELEMOST_ROOM to a dedicated test conference")
	}
	defer utils.SetLevel(utils.Level())
	utils.SetLevel(utils.LevelPackets)
	cfg := transport.DefaultConfig()
	lanes := min(5, envIntDefault("OPENFLUX_TEST_TELEMOST_LANES", 1))
	start := func(exit bool) (transport.Transport, *TelemostGroup) {
		g := NewTelemostGroup("", room, lanes, exit, cfg)
		tr := transport.NewBatchedTransport(transport.NewStripedTransportAuto(g.Lanes(), g, lanes, false))
		t.Cleanup(func() { tr.Stop() })
		if err := tr.Start(); err != nil {
			t.Fatalf("start failed exit=%v", exit)
		}
		deadline := time.Now().Add(25 * time.Second)
		for time.Now().Before(deadline) {
			if tr.IsConnected() {
				t.Logf("publisher ready exit=%v", exit)
				return tr, g
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("no publisher exit=%v", exit)
		return nil, nil
	}
	guest, server := start(true)
	packet := make([]byte, 800)
	if _, err := rand.Read(packet); err != nil {
		t.Fatal(err)
	}
	packet[0] = 0
	var requests, replies, fresh atomic.Int64
	guest.Receive(func(b []byte) {
		if len(b) == len(packet) && bytes.Equal(b[1:], packet[1:]) {
			requests.Add(1)
			_ = guest.Send(b)
		}
	})
	client, local := start(false)
	client.Receive(func(b []byte) {
		if len(b) == len(packet) && bytes.Equal(b[1:], packet[1:]) {
			if b[0] == 1 {
				fresh.Add(1)
			}
			replies.Add(1)
		}
	})
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	var last int64
	end := min(300, max(75, envIntDefault("OPENFLUX_TEST_TELEMOST_SECONDS", 75))) * 10
	for i := 1; i <= end; i++ {
		<-tick.C
		if i == 301 {
			transport.ForceReconnect(client)
			packet[0] = 1
		}
		_ = client.Send(packet)
		if i%50 == 0 {
			n := replies.Load()
			t.Logf("s=%d request=%d reply=%d delta=%d watching=%d/%d ready=%v/%v", i/10, requests.Load(), n, n-last, len(server.Watching()), len(local.Watching()), guest.IsConnected(), client.IsConnected())
			if i == end {
				t.Logf("fresh replies after reconnect: %d", fresh.Load())
			}
			if i == end && fresh.Load() < 100 {
				t.Errorf("only %d post-reconnect replies", fresh.Load())
			}
			if (i == 300 || i >= 650) && n == last {
				t.Errorf("no return traffic at %ds", i/10)
			}
			last = n
		}
	}
}
