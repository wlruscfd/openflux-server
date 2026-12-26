package dion

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

func guestReleaseChecksum(payloads [][]byte) string {
	h := sha256.New()
	for _, p := range payloads {
		_, _ = h.Write(p)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (m *mockDion) activeChatCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.chats)
}

func waitGuestCondition(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

func TestGuestOnlyOptionsAndOldWire(t *testing.T) {
	eventURL := "https://dion.vc/event/mock"
	for _, params := range []map[string]interface{}{
		{"mode": "turn"},
		{"turn_source": "control"},
		{"control_url": "http://127.0.0.1:1"},
		{"key_token": "kt"},
		{"guests": 5},
		{"guests": 2, "lane": 3},
	} {
		if _, err := NewClientTransport(eventURL, transport.DefaultConfig(), params, false); err == nil {
			t.Fatalf("turn/invalid params accepted: %v", params)
		}
	}
	old, err := NewClientTransport(eventURL, transport.DefaultConfig(), nil, false)
	if err != nil {
		t.Fatalf("old single create: %v", err)
	}
	if _, ok := old.(*Transport); !ok {
		t.Fatalf("old single type=%T, want *dion.Transport", old)
	}
	if _, err := NewClientTransport(eventURL, transport.DefaultConfig(), map[string]interface{}{"guests": 1, "lane": 1}, true); err != nil {
		t.Fatalf("old exit single: %v", err)
	}
	multi, err := NewClientTransport(eventURL, transport.DefaultConfig(), map[string]interface{}{"guests": 4}, false)
	if err != nil {
		t.Fatalf("multi create: %v", err)
	}
	mt, ok := multi.(*MultiTransport)
	if !ok {
		t.Fatalf("multi type=%T, want *dion.MultiTransport", multi)
	}
	if !mt.ReliableIngress() {
		t.Fatal("multi transport ReliableIngress()=false, want true")
	}
	if len(mt.Lanes()) != 4 {
		t.Fatalf("multi lanes=%d, want 4", len(mt.Lanes()))
	}
	// Old OFD2 signal at lane=1 carries no lane field; lane>1 carries it.
	oldSig := encodeDCSignal(dcSignal{Kind: "offer", Tag: "t", Gen: 1, N: 1, Q: "q", SDP: "s"})
	if !decodeDCSignalHasNoLane(oldSig) {
		t.Fatalf("old OFD2 signal gained a lane field: %q", oldSig)
	}
	laneSig := encodeDCSignal(dcSignal{Kind: "offer", Tag: "t", Gen: 1, N: 1, Q: "q", Lane: 3, SDP: "s"})
	sig, ok := decodeDCSignal(laneSig)
	if !ok || sig.Lane != 3 {
		t.Fatalf("lane signal decode=%+v ok=%v", sig, ok)
	}
}

func decodeDCSignalHasNoLane(raw string) bool {
	if len(raw) < len(dcSignalPrefix) {
		return false
	}
	sig, ok := decodeDCSignal(raw)
	if !ok {
		return false
	}
	return sig.Lane == 0
}

func TestGuestReleaseMultiStreamEndToEnd(t *testing.T) {
	for _, guests := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("guests=%d", guests), func(t *testing.T) {
			mock := startMockDion(t, nil)
			exitMulti, exitBatched, exitLanes := newGuestSide(t, mock, guests, true)
			clientMulti, clientBatched, clientLanes := newGuestSide(t, mock, guests, false)
			if !clientMulti.ReliableIngress() || !exitMulti.ReliableIngress() {
				t.Fatal("guest multi transports must use reliable striped ingress")
			}
			if len(clientMulti.Lanes()) != guests || len(exitMulti.Lanes()) != guests {
				t.Fatalf("lane count mismatch client=%d exit=%d want=%d", len(clientMulti.Lanes()), len(exitMulti.Lanes()), guests)
			}
			echoQ := make(chan []byte, 4096)
			echoStop := make(chan struct{})
			var echoWG sync.WaitGroup
			echoWG.Add(1)
			go func() {
				defer echoWG.Done()
				for {
					select {
					case p := <-echoQ:
						_ = sendWithBackpressure(exitBatched, p, 15*time.Second)
					case <-echoStop:
						return
					}
				}
			}()
			exitBatched.Receive(func(p []byte) {
				select {
				case echoQ <- append([]byte(nil), p...):
				default:
				}
			})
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

			got := make(chan []byte, 4096)
			clientBatched.Receive(func(p []byte) {
				select {
				case got <- append([]byte(nil), p...):
				default:
				}
			})
			type payloadSet struct {
				payloads [][]byte
				indices  []uint32
				want     map[uint32][]byte
			}
			makeSet := func(offset, count, size int) payloadSet {
				ps := make([][]byte, count)
				indices := make([]uint32, count)
				want := make(map[uint32][]byte, count)
				for i := 0; i < count; i++ {
					idx := offset + i
					p := incompressiblePayload(idx, size+(i%13)*17)
					ps[i] = p
					indices[i] = uint32(idx)
					want[uint32(idx)] = p
				}
				return payloadSet{payloads: ps, indices: indices, want: want}
			}
			receiveSet := func(set payloadSet, timeout time.Duration, what string) [][]byte {
				var mu sync.Mutex
				seen := make(map[uint32]int)
				receivedByIndex := make(map[uint32][]byte, len(set.payloads))
				bad := 0
				done := make(chan struct{})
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
							if w, ok := set.want[idx]; !ok || !bytes.Equal(w, p) {
								bad++
							} else {
								seen[idx]++
								receivedByIndex[idx] = append([]byte(nil), p...)
							}
							mu.Unlock()
						case <-done:
							return
						}
					}
				}()
				deadline := time.Now().Add(timeout)
				for time.Now().Before(deadline) {
					mu.Lock()
					n, b := len(seen), bad
					mu.Unlock()
					if b > 0 {
						close(done)
						t.Fatalf("%s integrity failures=%d", what, b)
					}
					if n >= len(set.payloads) {
						break
					}
					time.Sleep(20 * time.Millisecond)
				}
				close(done)
				mu.Lock()
				defer mu.Unlock()
				ordered := make([][]byte, 0, len(set.payloads))
				for _, idx := range set.indices {
					if seen[idx] != 1 {
						t.Fatalf("%s payload idx=%d count=%d, want 1 (received=%d/%d)", what, idx, seen[idx], len(seen), len(set.payloads))
					}
					ordered = append(ordered, receivedByIndex[idx])
				}
				if len(ordered) != len(set.payloads) {
					t.Fatalf("%s received=%d want=%d", what, len(ordered), len(set.payloads))
				}
				return ordered
			}
			sendSet := func(set payloadSet, timeout time.Duration) {
				var wg sync.WaitGroup
				for _, p := range set.payloads {
					wg.Add(1)
					go func(p []byte) {
						defer wg.Done()
						if err := sendWithBackpressure(clientBatched, p, timeout); err != nil {
							t.Errorf("send: %v", err)
						}
					}(p)
				}
				wg.Wait()
			}

			burst := makeSet(0, 256, 3000)
			start := time.Now()
			sendSet(burst, 30*time.Second)
			burstRecv := receiveSet(burst, 30*time.Second, "concurrent burst")
			burstDuration := time.Since(start)
			if guestReleaseChecksum(burst.payloads) != guestReleaseChecksum(burstRecv) {
				t.Fatal("concurrent burst checksum mismatch")
			}
			t.Logf("GUEST_RELEASE_BURST guests=%d payloads=%d bytes=%d duration=%s checksum=%s loss=0",
				guests, len(burst.payloads), totalBytes(burst.payloads), burstDuration, guestReleaseChecksum(burstRecv))

			// Pause: connection and lanes stay up without traffic, then traffic resumes.
			time.Sleep(600 * time.Millisecond)
			for i, l := range clientLanes {
				if !l.IsConnected() {
					t.Fatalf("client lane %d disconnected during pause", i+1)
				}
			}
			pauseSet := makeSet(1000, 24, 700)
			sendSet(pauseSet, 15*time.Second)
			pauseRecv := receiveSet(pauseSet, 15*time.Second, "post-pause")
			if guestReleaseChecksum(pauseSet.payloads) != guestReleaseChecksum(pauseRecv) {
				t.Fatal("post-pause checksum mismatch")
			}
			t.Logf("GUEST_RELEASE_PAUSE guests=%d pause_ms=600 payloads=%d bytes=%d checksum=%s",
				guests, len(pauseSet.payloads), totalBytes(pauseSet.payloads), guestReleaseChecksum(pauseRecv))

			time.Sleep(300 * time.Millisecond)
			active := 0
			for _, st := range clientMulti.LaneStats() {
				t.Logf("GUEST_RELEASE_LANE guests=%d lane=%d connected=%v sent=%d recv=%d packets=%d/%d pair=%s->%s",
					guests, st.Lane, st.Connected, st.BytesSent, st.BytesReceived, st.PacketsSent, st.PacketsRecv, st.LocalType, st.RemoteType)
				if st.Connected && st.BytesSent > 0 && st.BytesReceived > 0 {
					active++
				}
			}
			if active != guests {
				t.Fatalf("active lanes=%d want=%d", active, guests)
			}

			if guests > 1 {
				// Loss of one guest: stop lane 2 on both ends; the rest must keep carrying traffic.
				if err := clientLanes[1].Stop(); err != nil {
					t.Fatalf("stop client lane 2: %v", err)
				}
				if err := exitLanes[1].Stop(); err != nil {
					t.Fatalf("stop exit lane 2: %v", err)
				}
				waitGuestCondition(t, 5*time.Second, "remaining lanes connected", func() bool { return clientBatched.IsConnected() })
				dropSet := makeSet(2000, 24, 900)
				sendSet(dropSet, 15*time.Second)
				dropRecv := receiveSet(dropSet, 15*time.Second, "after lane drop")
				if guestReleaseChecksum(dropSet.payloads) != guestReleaseChecksum(dropRecv) {
					t.Fatal("after-drop checksum mismatch")
				}
				if clientLanes[1].IsConnected() {
					t.Fatal("stopped lane reported connected")
				}
				remaining := 0
				for i, st := range clientMulti.LaneStats() {
					if i == 1 {
						continue
					}
					if st.Connected && st.BytesSent > 0 && st.BytesReceived > 0 {
						remaining++
					}
				}
				t.Logf("GUEST_RELEASE_DROP guests=%d stopped_lane=2 remaining_active=%d payloads=%d checksum=%s loss=0",
					guests, remaining, len(dropSet.payloads), guestReleaseChecksum(dropRecv))
				if remaining < 1 {
					t.Fatal("no remaining active guest lanes after drop")
				}
			}

			// Full cleanup after stop.
			_ = clientBatched.Stop()
			_ = exitBatched.Stop()
			close(echoStop)
			echoWG.Wait()
			waitGuestCondition(t, 10*time.Second, "all lanes disconnected after stop", func() bool {
				for _, l := range clientLanes {
					if l.IsConnected() {
						return false
					}
				}
				for _, l := range exitLanes {
					if l.IsConnected() {
						return false
					}
				}
				return true
			})
			waitGuestCondition(t, 10*time.Second, "all DION chats closed", func() bool { return mock.activeChatCount() == 0 })
			t.Logf("GUEST_RELEASE_CLEANUP guests=%d lanes_disconnected=true active_chats=%d", guests, mock.activeChatCount())
		})
	}
}

func totalBytes(payloads [][]byte) int {
	n := 0
	for _, p := range payloads {
		n += len(p)
	}
	return n
}

var _ atomic.Int64
