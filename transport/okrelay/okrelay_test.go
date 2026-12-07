package okrelay

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

func localFactory(addr string) ConnFactory {
	return func(ctx context.Context) (net.PacketConn, net.Addr, error) {
		conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			return nil, nil, err
		}
		peer, err := net.ResolveUDPAddr("udp4", addr)
		if err != nil {
			conn.Close()
			return nil, nil, err
		}
		return conn, peer, nil
	}
}

func waitConnected(t *testing.T, tr transport.Transport) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if tr.IsConnected() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("transport did not connect")
}

func TestLoopbackSession(t *testing.T) {
	listener := NewListener("127.0.0.1:0", "shared-secret", transport.DefaultConfig())
	if err := listener.Start(); err != nil {
		t.Fatalf("listener start: %v", err)
	}
	defer listener.Stop()

	client := NewClientWithFactory("shared-secret", transport.DefaultConfig(), localFactory(listener.LocalAddr()))
	if err := client.Start(); err != nil {
		t.Fatalf("client start: %v", err)
	}
	defer client.Stop()

	waitConnected(t, client)

	fromClient := make(chan []byte, 1)
	listener.Receive(func(b []byte) { fromClient <- append([]byte(nil), b...) })
	fromListener := make(chan []byte, 1)
	client.Receive(func(b []byte) { fromListener <- append([]byte(nil), b...) })

	if err := client.Send([]byte("hello listener")); err != nil {
		t.Fatalf("client send: %v", err)
	}
	select {
	case got := <-fromClient:
		if string(got) != "hello listener" {
			t.Fatalf("listener got %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("listener did not receive")
	}

	if err := listener.Send([]byte("hello client")); err != nil {
		t.Fatalf("listener send: %v", err)
	}
	select {
	case got := <-fromListener:
		if string(got) != "hello client" {
			t.Fatalf("client got %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("client did not receive")
	}
}

func TestWrongSecretDoesNotConnect(t *testing.T) {
	listener := NewListener("127.0.0.1:0", "right-secret", transport.DefaultConfig())
	if err := listener.Start(); err != nil {
		t.Fatalf("listener start: %v", err)
	}
	defer listener.Stop()

	client := NewClientWithFactory("wrong-secret", transport.DefaultConfig(), localFactory(listener.LocalAddr()))
	if err := client.Start(); err != nil {
		t.Fatalf("client start: %v", err)
	}
	defer client.Stop()

	time.Sleep(1500 * time.Millisecond)
	if client.IsConnected() {
		t.Fatal("client with the wrong secret connected")
	}
}

func TestReplayWindow(t *testing.T) {
	var w replayWindow
	if !w.ok(10) {
		t.Fatal("first counter rejected")
	}
	if w.ok(10) {
		t.Fatal("duplicate accepted")
	}
	if !w.ok(100) {
		t.Fatal("forward jump rejected")
	}
	if !w.ok(50) {
		t.Fatal("unseen in-window counter rejected")
	}
	if w.ok(30) {
		t.Fatal("counter outside the window accepted")
	}
	if w.ok(100) {
		t.Fatal("duplicate after a jump accepted")
	}
	if !w.ok(99) {
		t.Fatal("unseen counter just below max rejected")
	}
}

func TestFirstTurnAddr(t *testing.T) {
	got, err := firstTurnAddr([]string{"turns:x:1", "turn:1.2.3.4:19302?transport=udp"})
	if err != nil {
		t.Fatal(err)
	}
	if got != "1.2.3.4:19302" {
		t.Fatalf("addr = %q", got)
	}
	if _, err := firstTurnAddr(nil); err == nil {
		t.Fatal("expected an error without turn: URLs")
	}
}
