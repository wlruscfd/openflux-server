package dion

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/script"
)

func candidateDionJSSource(t *testing.T) []byte {
	t.Helper()
	path := filepath.Join("..", "..", "..", "openflux-transports", "dion", "src", "dion.js")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Skipf("candidate DION JS source unavailable at %s: %v", path, err)
	}
	return raw
}

func newCandidateJSGuest(t *testing.T, src []byte, mock *mockDion, guests, lane int, exit bool) *script.ScriptTransport {
	t.Helper()
	eventURL, hosts := mock.override("mock")
	suffix := fmt.Sprintf("\nDION_DEFAULTS.gateway=%q; DION_DEFAULTS.chats=%q; DION_DEFAULTS.envs=%q; DION_DEFAULTS.socket=%q;", hosts.Gateway, hosts.Chats, "", hosts.Socket)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("keygen: %v", err)
	}
	pkg := filepath.Join(t.TempDir(), "dion.flux")
	if err := script.WritePackage(pkg, script.PackageManifest{ID: "dion", Name: "DION", Version: "1.1.1", Wire: 2, API: 2}, append(bytes.Clone(src), []byte(suffix)...), nil, priv, true); err != nil {
		t.Fatalf("package: %v", err)
	}
	params := map[string]any{
		"exit":   exit,
		"guests": fmt.Sprintf("%d", guests),
		"lane":   fmt.Sprintf("%d", lane),
	}
	tr, err := script.New("dion", pkg, pub, eventURL, params, transport.DefaultConfig())
	if err != nil {
		t.Fatalf("script.New: %v", err)
	}
	return tr
}

func TestGuestJSReleaseSingleOldProfile(t *testing.T) {
	src := candidateDionJSSource(t)
	mock := startMockDion(t, nil)
	exitJS := newCandidateJSGuest(t, src, mock, 1, 1, true)
	clientJS := newCandidateJSGuest(t, src, mock, 1, 1, false)
	exit := transport.NewBatchedTransport(exitJS)
	client := transport.NewBatchedTransport(clientJS)
	echoQ := make(chan []byte, 256)
	echoStop := make(chan struct{})
	var echoWG sync.WaitGroup
	echoWG.Add(1)
	go func() {
		defer echoWG.Done()
		for {
			select {
			case p := <-echoQ:
				_ = sendWithBackpressure(exit, p, 10*time.Second)
			case <-echoStop:
				return
			}
		}
	}()
	exit.Receive(func(p []byte) { echoQ <- append([]byte(nil), p...) })
	got := make(chan []byte, 256)
	client.Receive(func(p []byte) { got <- append([]byte(nil), p...) })
	if err := exit.Start(); err != nil {
		t.Fatalf("exit start: %v", err)
	}
	if err := client.Start(); err != nil {
		t.Fatalf("client start: %v", err)
	}
	waitConnectedTransport(t, client, 25*time.Second)
	waitConnectedTransport(t, exit, 25*time.Second)
	const rounds = 24
	payloads := make([][]byte, rounds)
	want := make(map[uint32][]byte, rounds)
	for i := range payloads {
		payloads[i] = incompressiblePayload(i, 900+i*7)
		want[uint32(i)] = payloads[i]
	}
	var wg sync.WaitGroup
	for _, p := range payloads {
		wg.Add(1)
		go func(p []byte) {
			defer wg.Done()
			if err := sendWithBackpressure(client, p, 15*time.Second); err != nil {
				t.Errorf("send: %v", err)
			}
		}(p)
	}
	wg.Wait()
	seen := make(map[uint32]bool)
	deadline := time.After(20 * time.Second)
	for len(seen) < rounds {
		select {
		case p := <-got:
			idx := binary.BigEndian.Uint32(p[:4])
			if !bytes.Equal(p, want[idx]) {
				t.Fatalf("old JS profile integrity mismatch idx=%d", idx)
			}
			seen[idx] = true
		case <-deadline:
			t.Fatalf("old JS profile received %d/%d", len(seen), rounds)
		}
	}
	st := clientJS.Stats()
	t.Logf("GUEST_JS_OLD_PROFILE payloads=%d checksum=%s tx=%d rx=%d loss=0", rounds, guestReleaseChecksum(payloads), st.BytesSent, st.BytesReceived)
	_ = client.Stop()
	_ = exit.Stop()
	close(echoStop)
	echoWG.Wait()
	_ = clientJS.Stop()
	_ = exitJS.Stop()
	waitGuestCondition(t, 10*time.Second, "old JS profile chats closed", func() bool { return mock.activeChatCount() == 0 })
	t.Logf("GUEST_JS_OLD_PROFILE_CLEANUP disconnected=%v active_chats=%d", !clientJS.IsConnected() && !exitJS.IsConnected(), mock.activeChatCount())
}

func TestGuestJSReleaseMultiStream(t *testing.T) {
	src := candidateDionJSSource(t)
	for _, guests := range []int{2, 4} {
		t.Run(fmt.Sprintf("guests=%d", guests), func(t *testing.T) {
			mock := startMockDion(t, nil)
			exitJS := make([]*script.ScriptTransport, guests)
			clientJS := make([]*script.ScriptTransport, guests)
			exitLanes := make([]transport.Transport, guests)
			clientLanes := make([]transport.Transport, guests)
			for i := 0; i < guests; i++ {
				exitJS[i] = newCandidateJSGuest(t, src, mock, guests, i+1, true)
				clientJS[i] = newCandidateJSGuest(t, src, mock, guests, i+1, false)
				exitLanes[i] = exitJS[i]
				clientLanes[i] = clientJS[i]
			}
			exitStripe := transport.NewStripedTransport(exitLanes)
			exitStripe.SetReliableIngress(true)
			clientStripe := transport.NewStripedTransport(clientLanes)
			clientStripe.SetReliableIngress(true)
			if !clientStripe.ReliableIngress() || !exitStripe.ReliableIngress() {
				t.Fatal("JS multi stripes must use reliable ingress")
			}
			exit := transport.NewBatchedTransport(exitStripe)
			client := transport.NewBatchedTransport(clientStripe)
			echoQ := make(chan []byte, 2048)
			echoStop := make(chan struct{})
			var echoWG sync.WaitGroup
			echoWG.Add(1)
			go func() {
				defer echoWG.Done()
				for {
					select {
					case p := <-echoQ:
						_ = sendWithBackpressure(exit, p, 15*time.Second)
					case <-echoStop:
						return
					}
				}
			}()
			exit.Receive(func(p []byte) {
				select {
				case echoQ <- append([]byte(nil), p...):
				default:
				}
			})
			got := make(chan []byte, 2048)
			client.Receive(func(p []byte) {
				select {
				case got <- append([]byte(nil), p...):
				default:
				}
			})
			if err := exit.Start(); err != nil {
				t.Fatalf("exit start: %v", err)
			}
			if err := client.Start(); err != nil {
				t.Fatalf("client start: %v", err)
			}
			waitConnectedTransport(t, client, 30*time.Second)
			waitConnectedTransport(t, exit, 30*time.Second)
			for i := 0; i < guests; i++ {
				waitGuestCondition(t, 20*time.Second, fmt.Sprintf("JS lane %d connected", i+1), func() bool {
					return clientJS[i].IsConnected() && exitJS[i].IsConnected()
				})
			}
			type batch struct {
				payloads [][]byte
				indices  []uint32
				want     map[uint32][]byte
			}
			makeBatch := func(offset, count, size int) batch {
				ps := make([][]byte, count)
				idx := make([]uint32, count)
				want := make(map[uint32][]byte, count)
				for i := 0; i < count; i++ {
					p := incompressiblePayload(offset+i, size+(i%11)*19)
					ps[i] = p
					idx[i] = uint32(offset + i)
					want[uint32(offset+i)] = p
				}
				return batch{payloads: ps, indices: idx, want: want}
			}
			sendBatch := func(b batch, timeout time.Duration) {
				var wg sync.WaitGroup
				for _, p := range b.payloads {
					wg.Add(1)
					go func(p []byte) {
						defer wg.Done()
						if err := sendWithBackpressure(client, p, timeout); err != nil {
							t.Errorf("send: %v", err)
						}
					}(p)
				}
				wg.Wait()
			}
			recvBatch := func(b batch, timeout time.Duration, what string) [][]byte {
				var mu sync.Mutex
				seen := make(map[uint32]int)
				byIdx := make(map[uint32][]byte, len(b.payloads))
				bad := 0
				for time.Now().Before(time.Now().Add(0)) {
				}
				deadline := time.After(timeout)
				for len(seen) < len(b.payloads) {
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
						if w, ok := b.want[idx]; !ok || !bytes.Equal(w, p) {
							bad++
						} else {
							seen[idx]++
							byIdx[idx] = append([]byte(nil), p...)
						}
						mu.Unlock()
					case <-deadline:
						t.Fatalf("%s received %d/%d", what, len(seen), len(b.payloads))
					}
				}
				mu.Lock()
				defer mu.Unlock()
				out := make([][]byte, 0, len(b.payloads))
				for _, idx := range b.indices {
					if seen[idx] != 1 {
						t.Fatalf("%s idx=%d count=%d", what, idx, seen[idx])
					}
					out = append(out, byIdx[idx])
				}
				if bad > 0 {
					t.Fatalf("%s integrity failures=%d", what, bad)
				}
				return out
			}
			burst := makeBatch(0, 128, 2000)
			start := time.Now()
			sendBatch(burst, 25*time.Second)
			burstRecv := recvBatch(burst, 25*time.Second, "JS burst")
			if guestReleaseChecksum(burst.payloads) != guestReleaseChecksum(burstRecv) {
				t.Fatal("JS burst checksum mismatch")
			}
			t.Logf("GUEST_JS_BURST guests=%d payloads=%d bytes=%d duration=%s checksum=%s loss=0",
				guests, len(burst.payloads), totalBytes(burst.payloads), time.Since(start), guestReleaseChecksum(burstRecv))

			time.Sleep(500 * time.Millisecond)
			pause := makeBatch(1000, 16, 600)
			sendBatch(pause, 15*time.Second)
			pauseRecv := recvBatch(pause, 15*time.Second, "JS pause")
			if guestReleaseChecksum(pause.payloads) != guestReleaseChecksum(pauseRecv) {
				t.Fatal("JS pause checksum mismatch")
			}
			t.Logf("GUEST_JS_PAUSE guests=%d pause_ms=500 payloads=%d checksum=%s", guests, len(pause.payloads), guestReleaseChecksum(pauseRecv))

			time.Sleep(300 * time.Millisecond)
			active := 0
			for i := 0; i < guests; i++ {
				st := clientJS[i].Stats()
				t.Logf("GUEST_JS_LANE guests=%d lane=%d connected=%v tx=%d rx=%d", guests, i+1, clientJS[i].IsConnected(), st.BytesSent, st.BytesReceived)
				if clientJS[i].IsConnected() && st.BytesSent > 0 && st.BytesReceived > 0 {
					active++
				}
			}
			if active != guests {
				t.Fatalf("active JS lanes=%d want=%d", active, guests)
			}

			if guests > 1 {
				_ = clientJS[1].Stop()
				_ = exitJS[1].Stop()
				waitGuestCondition(t, 5*time.Second, "JS remaining lanes connected", func() bool { return client.IsConnected() })
				dropBatch := makeBatch(2000, 16, 700)
				sendBatch(dropBatch, 15*time.Second)
				dropRecv := recvBatch(dropBatch, 15*time.Second, "JS drop")
				if guestReleaseChecksum(dropBatch.payloads) != guestReleaseChecksum(dropRecv) {
					t.Fatal("JS drop checksum mismatch")
				}
				remaining := 0
				for i := 0; i < guests; i++ {
					if i == 1 {
						continue
					}
					st := clientJS[i].Stats()
					if clientJS[i].IsConnected() && st.BytesSent > 0 && st.BytesReceived > 0 {
						remaining++
					}
				}
				t.Logf("GUEST_JS_DROP guests=%d stopped_lane=2 remaining_active=%d checksum=%s loss=0", guests, remaining, guestReleaseChecksum(dropRecv))
			}
			_ = client.Stop()
			_ = exit.Stop()
			close(echoStop)
			echoWG.Wait()
			for i := 0; i < guests; i++ {
				_ = clientJS[i].Stop()
				_ = exitJS[i].Stop()
			}
			waitGuestCondition(t, 10*time.Second, "JS chats closed", func() bool { return mock.activeChatCount() == 0 })
			t.Logf("GUEST_JS_CLEANUP guests=%d active_chats=%d", guests, mock.activeChatCount())
		})
	}
}
