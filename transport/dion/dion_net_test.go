package dion

import (
	"bytes"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

func TestDataChannelOnly(t *testing.T) {
	a := NewTransport("test", transport.DefaultConfig(), true)
	b := NewTransport("test", transport.DefaultConfig(), false)
	got := make(chan []byte, 2)
	b.Receive(func(p []byte) { got <- bytes.Clone(p) })
	signals := make(chan string, 8)
	for _, tr := range []*Transport{a, b} {
		s := &session{}
		if err := tr.startDCLink(s); err != nil {
			t.Fatal(err)
		}
		tr.session.Store(s)
		s.link.sendSignal = func(text string) { signals <- text }
		defer s.close()
	}
	left, right := a.session.Load(), b.session.Load()
	if err := left.link.offer(); err != nil {
		t.Fatal(err)
	}
	for _, target := range []*session{right, left} {
		select {
		case text := <-signals:
			sig, ok := decodeDCSignal(text)
			if !ok {
				t.Fatal("expected signaling only")
			}
			target.link.handleSignal(sig)
		case <-time.After(5 * time.Second):
			t.Fatal("missing signal")
		}
	}
	for _, s := range []*session{left, right} {
		select {
		case <-s.ready:
		case <-time.After(10 * time.Second):
			t.Fatal("data channel did not open")
		}
	}
	payload := bytes.Repeat([]byte{0x42}, 8192)
	if err := a.Send(payload); err != nil {
		t.Fatal(err)
	}
	select {
	case data := <-got:
		if !bytes.Equal(data, payload) {
			t.Fatal("invalid payload")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no payload")
	}
	left.close()
	if a.Send(payload) == nil || len(signals) != 0 {
		t.Fatal("unexpected fallback")
	}
}

func TestDionICEProtection(t *testing.T) {
	var calls atomic.Int32
	transport.SetProtector(func(int) bool {
		calls.Add(1)
		return true
	})
	defer transport.SetProtector(nil)
	link, err := newDCLink(nil, "test", true, func(string) {}, func([]byte) {}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer link.close()
	offer, err := link.pc.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	done := webrtc.GatheringCompletePromise(link.pc)
	if err := link.pc.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("ICE gathering timed out")
	}
	if calls.Load() == 0 {
		t.Fatal("ICE sockets were not protected")
	}
}
