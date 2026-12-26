package dion

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

func waitConnectedTransport(t *testing.T, tr transport.Transport, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if tr.IsConnected() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("transport did not connect in %v", timeout)
}

func randomID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return prefix + hex.EncodeToString(b[:])
}

func incompressiblePayload(index, size int) []byte {
	p := make([]byte, size)
	binary.BigEndian.PutUint32(p[0:4], uint32(index))
	_, _ = rand.Read(p[4:])
	return p
}

func sendWithBackpressure(tr transport.Transport, payload []byte, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		err := tr.Send(payload)
		if err == nil {
			return nil
		}
		if !strings.Contains(err.Error(), "queue full") && !strings.Contains(err.Error(), "full") {
			return err
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func newGuestSide(t *testing.T, mock *mockDion, guests int, exit bool) (*MultiTransport, *transport.BatchedTransport, []*Transport) {
	t.Helper()
	eventURL, hosts := mock.override("mock")
	lanes := make([]*Transport, 0, guests)
	wires := make([]transport.Transport, 0, guests)
	for i := 1; i <= guests; i++ {
		tr, err := newTransportWithOptions(eventURL, transport.DefaultConfig(), exit, Options{
			Guests: guests,
			Lane:   i,
			Hosts:  hosts,
		})
		if err != nil {
			t.Fatalf("new lane %d: %v", i, err)
		}
		lanes = append(lanes, tr)
		wires = append(wires, tr)
	}
	multi := newMultiTransport(lanes, wires)
	return multi, transport.NewBatchedTransport(multi), lanes
}

func waitAllLanesConnected(t *testing.T, lanes []*Transport, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		all := true
		for _, l := range lanes {
			if !l.IsConnected() {
				all = false
				break
			}
		}
		if all {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("not all lanes connected")
}

func sendAndExpectEcho(t *testing.T, tr transport.Transport, recv <-chan []byte, payload []byte, timeout time.Duration) {
	t.Helper()
	if err := tr.Send(payload); err != nil {
		t.Fatalf("send: %v", err)
	}
	deadline := time.After(timeout)
	for {
		select {
		case p := <-recv:
			if bytes.Equal(p, payload) {
				return
			}
		case <-deadline:
			t.Fatalf("echo missing (%d bytes)", len(payload))
		}
	}
}

func TestGuestSingleOldTransportUnchanged(t *testing.T) {
	raw, err := NewClientTransport("https://dion.vc/event/mock", transport.DefaultConfig(), nil, false)
	if err != nil {
		t.Fatalf("NewClientTransport: %v", err)
	}
	if _, ok := raw.(*Transport); !ok {
		t.Fatalf("old single guest profile got %T, want *dion.Transport", raw)
	}
	rawExit, err := NewClientTransport("https://dion.vc/event/mock", transport.DefaultConfig(), nil, true)
	if err != nil {
		t.Fatalf("exit NewClientTransport: %v", err)
	}
	if _, ok := rawExit.(*Transport); !ok {
		t.Fatalf("old single exit got %T, want *dion.Transport", rawExit)
	}
}

func TestGuestMultiLanesMockDion(t *testing.T) {
	for _, guests := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("guests=%d", guests), func(t *testing.T) {
			mock := startMockDion(t, nil)
			exitMulti, exitBatched, exitLanes := newGuestSide(t, mock, guests, true)
			clientMulti, clientBatched, clientLanes := newGuestSide(t, mock, guests, false)
			defer func() {
				_ = clientBatched.Stop()
				_ = exitBatched.Stop()
			}()
			exitBatched.Receive(func(p []byte) { _ = exitBatched.Send(bytes.Clone(p)) })
			if err := exitBatched.Start(); err != nil {
				t.Fatalf("exit start: %v", err)
			}
			if err := clientBatched.Start(); err != nil {
				t.Fatalf("client start: %v", err)
			}
			waitAllLanesConnected(t, exitLanes, 25*time.Second)
			waitAllLanesConnected(t, clientLanes, 25*time.Second)
			waitConnectedTransport(t, clientBatched, 10*time.Second)
			waitConnectedTransport(t, exitBatched, 10*time.Second)
			if len(clientMulti.Lanes()) != guests || len(exitMulti.Lanes()) != guests {
				t.Fatalf("lane count mismatch: client=%d exit=%d want=%d", len(clientMulti.Lanes()), len(exitMulti.Lanes()), guests)
			}
			got := make(chan []byte, 512)
			clientBatched.Receive(func(p []byte) { got <- bytes.Clone(p) })
			const rounds = 160
			payloads := make([][]byte, rounds)
			wantByIndex := make(map[uint32][]byte, rounds)
			for i := range payloads {
				payloads[i] = incompressiblePayload(i, 1200+(i%17)*17)
				wantByIndex[uint32(i)] = payloads[i]
			}
			var mu sync.Mutex
			done := make(chan struct{})
			seen := make(map[uint32]int)
			bad := 0
			go func() {
				for {
					select {
					case p := <-got:
						if len(p) < 4 {
							mu.Lock()
							bad++
							mu.Unlock()
							continue
						}
						idx := binary.BigEndian.Uint32(p[:4])
						mu.Lock()
						if want, ok := wantByIndex[idx]; !ok || !bytes.Equal(want, p) {
							bad++
						} else {
							seen[idx]++
						}
						mu.Unlock()
					case <-done:
						return
					}
				}
			}()
			var wg sync.WaitGroup
			for _, p := range payloads {
				wg.Add(1)
				go func(p []byte) {
					defer wg.Done()
					if err := sendWithBackpressure(clientBatched, p, 20*time.Second); err != nil {
						t.Errorf("send: %v", err)
					}
				}(p)
			}
			wg.Wait()
			deadline := time.Now().Add(20 * time.Second)
			for {
				mu.Lock()
				n := len(seen)
				badCount := bad
				mu.Unlock()
				if badCount > 0 {
					t.Fatalf("payload integrity failures: %d", badCount)
				}
				if n >= rounds {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("received %d/%d echoes", n, rounds)
				}
				time.Sleep(20 * time.Millisecond)
			}
			close(done)
			mu.Lock()
			for idx := range wantByIndex {
				if seen[idx] != 1 {
					t.Fatalf("payload index %d count=%d", idx, seen[idx])
				}
			}
			mu.Unlock()
			time.Sleep(400 * time.Millisecond)
			stats := clientMulti.LaneStats()
			active := 0
			for _, st := range stats {
				if !st.Connected {
					t.Fatalf("lane %d disconnected: %+v", st.Lane, st)
				}
				if st.BytesSent > 0 && st.BytesReceived > 0 {
					active++
				}
			}
			if active != guests {
				t.Fatalf("active lanes=%d want=%d stats=%+v", active, guests, stats)
			}
			if guests > 1 {
				// Drop one guest session on both ends and keep using the rest.
				_ = clientLanes[1].Stop()
				_ = exitLanes[1].Stop()
				sendAndExpectEcho(t, clientBatched, got, bytes.Repeat([]byte{0x77, 0x66, 0x55}, 2048), 10*time.Second)
			}
		})
	}
}
