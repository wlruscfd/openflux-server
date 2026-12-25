package dion

import (
	"bytes"
	"sync"
	"testing"
	"time"
)

type testBus struct {
	mu    sync.Mutex
	peers map[string]*testPeer
}

type testPeer struct {
	bus  *testBus
	tag  string
	link *dcLink
	in   chan dcSignal
	recv chan []byte
}

func newTestBus() *testBus {
	return &testBus{peers: make(map[string]*testPeer)}
}

func (b *testBus) add(t *testing.T, tag string, offerer bool, gen int) *testPeer {
	t.Helper()
	p := &testPeer{bus: b, tag: tag, in: make(chan dcSignal, 512), recv: make(chan []byte, 32)}
	link, err := newDCLink(nil, tag, offerer, func(text string) {
		sig, ok := decodeDCSignal(text)
		if !ok {
			return
		}
		b.broadcast(tag, sig)
	}, func(data []byte) {
		select {
		case p.recv <- bytes.Clone(data):
		default:
		}
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	link.gen = gen
	if offerer {
		link.offerSeq = gen * 1000000
	}
	p.link = link
	b.mu.Lock()
	b.peers[tag] = p
	b.mu.Unlock()
	go p.pump()
	return p
}

func (p *testPeer) pump() {
	for {
		select {
		case <-p.link.stop:
			return
		case sig := <-p.in:
			p.link.handleSignal(sig)
		}
	}
}

func (b *testBus) broadcast(from string, sig dcSignal) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for tag, p := range b.peers {
		if tag == from {
			continue
		}
		select {
		case p.in <- sig:
		default:
		}
	}
}

func waitFor(t *testing.T, limit time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

func linkPeer(l *dcLink) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.peerTag
}

func linkRemote(l *dcLink) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lastRemote
}

func linkPending(l *dcLink) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.pending)
}

func drain(ch chan []byte) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

func exchangeBoth(t *testing.T, a, b *testPeer, label string) {
	t.Helper()
	drain(a.recv)
	drain(b.recv)
	forward := []byte("openflux-" + label + "-to-b")
	if err := a.link.send(forward); err != nil {
		t.Fatalf("%s a->b send: %v", label, err)
	}
	select {
	case got := <-b.recv:
		if !bytes.Equal(got, forward) {
			t.Fatalf("%s a->b payload mismatch", label)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s a->b packet missing", label)
	}
	back := []byte("openflux-" + label + "-to-a")
	if err := b.link.send(back); err != nil {
		t.Fatalf("%s b->a send: %v", label, err)
	}
	select {
	case got := <-a.recv:
		if !bytes.Equal(got, back) {
			t.Fatalf("%s b->a payload mismatch", label)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s b->a packet missing", label)
	}
}

func TestCompetingExitsOneOpens(t *testing.T) {
	bus := newTestBus()
	exitA := bus.add(t, "exit-a-00000001", true, 1)
	exitB := bus.add(t, "exit-b-00000002", true, 1)
	client := bus.add(t, "client-00000003", false, 1)
	defer exitA.link.close()
	defer exitB.link.close()
	defer client.link.close()

	if err := exitA.link.offer(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "client channel", func() bool { return client.link.isOpen() })
	waitFor(t, 15*time.Second, "first exit channel", func() bool { return exitA.link.isOpen() })

	if err := exitB.link.offer(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond)
	if exitB.link.isOpen() {
		t.Fatal("second exit opened a competing channel")
	}
	if got := linkPeer(client.link); got != exitA.tag {
		t.Fatalf("client pinned to %q, want %q", got, exitA.tag)
	}
	if got := linkPeer(exitB.link); got != "" {
		t.Fatalf("second exit accepted peer %q", got)
	}
	exchangeBoth(t, exitA, client, "selected-exit")
}

func TestClientAppliesExitRestartAndIgnoresForeign(t *testing.T) {
	bus := newTestBus()
	exitA := bus.add(t, "exit-a-00000001", true, 1)
	client := bus.add(t, "client-00000003", false, 1)
	defer exitA.link.close()
	defer client.link.close()

	if err := exitA.link.offer(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "initial channel", func() bool {
		return exitA.link.isOpen() && client.link.isOpen()
	})
	exchangeBoth(t, exitA, client, "initial")

	firstOffer := exitA.link.pc.LocalDescription().SDP
	firstN := exitA.link.offerSeq
	answerBefore := linkRemote(exitA.link)
	if err := exitA.link.offerRestart(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, "client applies restart offer", func() bool {
		return linkRemote(client.link) != "" && linkRemote(client.link) != firstOffer
	})
	waitFor(t, 10*time.Second, "exit gets restart answer", func() bool {
		cur := linkRemote(exitA.link)
		return cur != "" && cur != answerBefore
	})
	exchangeBoth(t, exitA, client, "after-restart")

	restartOffer := exitA.link.pc.LocalDescription().SDP
	restartN := exitA.link.offerSeq
	duplicate := dcSignal{Kind: "offer", Tag: exitA.tag, Gen: 1, N: restartN, SDP: restartOffer}
	client.link.handleSignal(duplicate)
	stale := dcSignal{Kind: "offer", Tag: exitA.tag, Gen: 1, N: firstN, SDP: firstOffer}
	client.link.handleSignal(stale)
	time.Sleep(300 * time.Millisecond)

	exitB := bus.add(t, "exit-b-00000002", true, 1)
	defer exitB.link.close()
	if err := exitB.link.offer(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(800 * time.Millisecond)
	if exitB.link.isOpen() || linkPeer(client.link) != exitA.tag {
		t.Fatal("foreign exit took over the pinned client")
	}
	exchangeBoth(t, exitA, client, "after-foreign")
}

func TestExitSwitchesClientAfterRestartOffer(t *testing.T) {
	bus := newTestBus()
	exitA := bus.add(t, "exit-a-00000001", true, 1)
	first := bus.add(t, "client-00000003", false, 1)
	defer exitA.link.close()
	defer first.link.close()

	if err := exitA.link.offer(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "first client channel", func() bool {
		return exitA.link.isOpen() && first.link.isOpen()
	})
	exchangeBoth(t, exitA, first, "first-client")
	first.link.close()
	waitFor(t, 5*time.Second, "exit link closes with its client", func() bool {
		select {
		case <-exitA.link.stop:
			return true
		default:
			return false
		}
	})

	second := bus.add(t, "client-00000004", false, 1)
	defer second.link.close()
	restarted := bus.add(t, "exit-a-00000001", true, 2)
	defer restarted.link.close()
	go restarted.link.retryLoop()
	waitFor(t, 15*time.Second, "second client channel", func() bool {
		return restarted.link.isOpen() && second.link.isOpen() && linkPeer(restarted.link) == second.tag
	})
	exchangeBoth(t, restarted, second, "second-client")
}

func TestEarlyCandidatesBufferedAndFiltered(t *testing.T) {
	bus := newTestBus()
	exitA := bus.add(t, "exit-a-00000001", true, 1)
	defer exitA.link.close()
	client := bus.add(t, "client-00000003", false, 1)
	defer client.link.close()

	candidate := "candidate:1 1 udp 2122260223 127.0.0.1 9 typ host"
	client.link.handleSignal(dcSignal{Kind: "ice", Tag: exitA.tag, Candidate: candidate})
	client.link.handleSignal(dcSignal{Kind: "ice", Tag: "exit-b-00000002", Candidate: candidate})
	if got := linkPending(client.link); got != 2 {
		t.Fatalf("buffered candidates = %d, want 2", got)
	}

	if err := exitA.link.offer(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "channel after buffered candidates", func() bool {
		return exitA.link.isOpen() && client.link.isOpen()
	})
	if got := linkPending(client.link); got != 0 {
		t.Fatalf("pending candidates after selection = %d, want 0", got)
	}
	if got := linkPeer(client.link); got != exitA.tag {
		t.Fatalf("client pinned to %q, want %q", got, exitA.tag)
	}
	client.link.handleSignal(dcSignal{Kind: "ice", Tag: "exit-b-00000002", Candidate: candidate})
	if got := linkPending(client.link); got != 0 {
		t.Fatalf("foreign candidate was buffered: %d", got)
	}
	exchangeBoth(t, exitA, client, "buffered")
}

func TestClientRenegotiatesAfterExitLinkRestart(t *testing.T) {
	bus := newTestBus()
	clientTag := "client-00000003"
	first := bus.add(t, "exit-a-00000001", true, 1)
	client := bus.add(t, clientTag, false, 1)
	defer first.link.close()
	defer client.link.close()

	if err := first.link.offer(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, "initial channel", func() bool {
		return first.link.isOpen() && client.link.isOpen()
	})
	exchangeBoth(t, first, client, "before-restart")

	first.link.close()
	second := bus.add(t, "exit-a-00000001", true, 2)
	defer second.link.close()
	go second.link.retryLoop()
	waitFor(t, 10*time.Second, "old client link closes on new generation", func() bool {
		select {
		case <-client.link.stop:
			return true
		default:
			return false
		}
	})

	client = bus.add(t, clientTag, false, 3)
	defer client.link.close()
	waitFor(t, 20*time.Second, "renegotiated channel", func() bool {
		return second.link.isOpen() && client.link.isOpen()
	})
	exchangeBoth(t, second, client, "after-restart")
}
