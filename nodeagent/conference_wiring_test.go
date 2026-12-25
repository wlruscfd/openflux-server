package nodeagent

import (
	"sync"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

type conferenceTestWire struct {
	mu   sync.Mutex
	peer *conferenceTestWire
	cb   func([]byte)
}

func newConferenceTestWirePair() (*conferenceTestWire, *conferenceTestWire) {
	a := &conferenceTestWire{}
	b := &conferenceTestWire{}
	a.peer = b
	b.peer = a
	return a, b
}

func (w *conferenceTestWire) Start() error { return nil }
func (w *conferenceTestWire) Stop() error  { return nil }

func (w *conferenceTestWire) Send(data []byte) error {
	cp := append([]byte(nil), data...)
	p := w.peer
	p.mu.Lock()
	cb := p.cb
	p.mu.Unlock()
	if cb != nil {
		cb(cp)
	}
	return nil
}

func (w *conferenceTestWire) Receive(cb func([]byte)) {
	w.mu.Lock()
	w.cb = cb
	w.mu.Unlock()
}

func (w *conferenceTestWire) IsConnected() bool               { return true }
func (w *conferenceTestWire) Stats() transport.TransportStats { return transport.TransportStats{} }

func waitConferencePacket(t *testing.T, ch <-chan []byte) string {
	t.Helper()
	select {
	case b := <-ch:
		return string(b)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for packet")
		return ""
	}
}

func TestManagedKtalkExitTransportIsCodec(t *testing.T) {
	t.Setenv("OPENFLUX_DION_MODULE", "")
	tr, err := newConferenceExitTransport("ktalk", "https://example.test/room")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := tr.(*transport.CodecTransport); !ok {
		t.Fatalf("ktalk exit transport is %T, want *transport.CodecTransport", tr)
	}
	dion, err := newConferenceExitTransport("dion", "https://example.test/room")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := dion.(*transport.BatchedTransport); !ok {
		t.Fatalf("dion exit transport is %T, want *transport.BatchedTransport unchanged", dion)
	}
}

func TestManagedKtalkExitAcceptsGoAndJSFrames(t *testing.T) {
	cases := []struct {
		name   string
		client func(transport.Transport) transport.Transport
	}{
		{"go-batch", func(inner transport.Transport) transport.Transport { return transport.NewBatchedTransport(inner) }},
		{"js-legacy", func(inner transport.Transport) transport.Transport { return transport.NewCompressedTransport(inner) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exitWire, clientWire := newConferenceTestWirePair()
			exit := newManagedKtalkExitTransport(exitWire)
			client := tc.client(clientWire)
			exitGot := make(chan []byte, 2)
			clientGot := make(chan []byte, 2)
			exit.Receive(func(b []byte) { exitGot <- append([]byte(nil), b...) })
			client.Receive(func(b []byte) { clientGot <- append([]byte(nil), b...) })
			if err := exit.Start(); err != nil {
				t.Fatalf("start exit: %v", err)
			}
			defer exit.Stop()
			if err := client.Start(); err != nil {
				t.Fatalf("start client: %v", err)
			}
			defer client.Stop()
			if err := client.Send([]byte("ping")); err != nil {
				t.Fatalf("client send: %v", err)
			}
			if got := waitConferencePacket(t, exitGot); got != "ping" {
				t.Fatalf("exit got %q, want ping", got)
			}
			if err := exit.Send([]byte("pong")); err != nil {
				t.Fatalf("exit send: %v", err)
			}
			if got := waitConferencePacket(t, clientGot); got != "pong" {
				t.Fatalf("client got %q, want pong", got)
			}
		})
	}
}
