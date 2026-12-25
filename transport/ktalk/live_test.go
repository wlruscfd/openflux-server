package ktalk

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/script"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

type liveSink struct {
	mu    sync.Mutex
	seen  map[uint32]int
	total int
	bytes int64
	last  time.Time
}

func newLiveSink() *liveSink {
	return &liveSink{seen: map[uint32]int{}}
}

func (s *liveSink) handle(p []byte) {
	s.mu.Lock()
	if len(p) >= 4 {
		s.seen[binary.BigEndian.Uint32(p[:4])]++
	}
	s.total++
	s.bytes += int64(len(p))
	s.last = time.Now()
	s.mu.Unlock()
}

func (s *liveSink) snapshot() (total int, bytes int64, dupes int, unique int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.seen {
		if c > 1 {
			dupes += c - 1
		}
		unique++
	}
	return s.total, s.bytes, dupes, unique
}

func (s *liveSink) waitFor(t *testing.T, wantUnique int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		_, _, _, unique := s.snapshot()
		if unique >= wantUnique {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	total, _, _, unique := s.snapshot()
	t.Fatalf("ktalk: received %d unique (%d packets), want %d", unique, total, wantUnique)
}

func liveRoom(t *testing.T) string {
	t.Helper()
	room := os.Getenv("KTALK_LIVE_ROOM")
	if room == "" {
		t.Skip("KTALK_LIVE_ROOM is not set: a ktalk room link is required")
	}
	if os.Getenv("KTALK_LIVE_DEBUG") != "" {
		utils.SetDebug(true)
	}
	return room
}

func makePacket(seq uint32, size int) []byte {
	if size < 4 {
		size = 4
	}
	p := make([]byte, size)
	binary.BigEndian.PutUint32(p[:4], seq)
	for i := 4; i < size; i++ {
		p[i] = byte(seq)
	}
	return p
}

func startConnected(t *testing.T, room string) (*Transport, time.Duration) {
	t.Helper()
	tr := NewTransport(room, nil, transport.DefaultConfig())
	t0 := time.Now()
	transport.SetEventCallback(tr, func(code, detail string) {
		t.Logf("LIVE-EVENT t+%dms %s %s", time.Since(t0).Milliseconds(), code, detail)
	})
	start := time.Now()
	if err := tr.Start(); err != nil {
		t.Fatal(err)
	}
	waitConnected(t, tr, 60*time.Second)
	return tr, time.Since(start)
}

func sendWithBackpressure(tr transport.Transport, pkt []byte, deadline time.Time) error {
	for {
		err := tr.Send(pkt)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func waitConnected(t *testing.T, tr transport.Transport, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if tr.IsConnected() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("ktalk: not connected after %v", timeout)
}

func waitDisconnected(t *testing.T, tr transport.Transport, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if !tr.IsConnected() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("ktalk: still connected after %v", timeout)
}

func TestLiveExchange(t *testing.T) {
	room := liveRoom(t)
	a, _ := startConnected(t, room)
	defer a.Stop()
	b, _ := startConnected(t, room)
	defer b.Stop()
	got := make(chan []byte, 16)
	b.Receive(func(p []byte) {
		select {
		case got <- append([]byte(nil), p...):
		default:
		}
	})
	time.Sleep(500 * time.Millisecond)

	payload := []byte("hello over ktalk")
	if err := a.Send(payload); err != nil {
		t.Fatalf("send: %v", err)
	}
	deadline := time.After(30 * time.Second)
	for {
		select {
		case p := <-got:
			if bytes.Equal(p, payload) {
				return
			}
		case <-deadline:
			t.Fatal("ktalk: payload was not delivered")
		}
	}
}

func TestLiveMeasure(t *testing.T) {
	room := liveRoom(t)
	sinkA, sinkB := newLiveSink(), newLiveSink()
	a, connectA := startConnected(t, room)
	defer a.Stop()
	b, connectB := startConnected(t, room)
	defer b.Stop()
	a.Receive(sinkA.handle)
	b.Receive(sinkB.handle)
	time.Sleep(800 * time.Millisecond)
	t.Logf("LIVE-MEASURE connect: A=%v B=%v", connectA.Round(time.Millisecond), connectB.Round(time.Millisecond))

	echo := make(chan time.Time, 16)
	sendAt := map[uint32]time.Time{}
	var mu sync.Mutex
	b.Receive(func(p []byte) {
		sinkB.handle(p)
		if len(p) == 64 && p[4] == 0xEE {
			q := append([]byte(nil), p...)
			q[4] = 0xEF
			_ = b.Send(q)
		}
	})
	a.Receive(func(p []byte) {
		sinkA.handle(p)
		if len(p) == 64 && p[4] == 0xEF && len(p) >= 4 {
			seq := binary.BigEndian.Uint32(p[:4])
			mu.Lock()
			t0, ok := sendAt[seq]
			mu.Unlock()
			if ok {
				echo <- t0
			}
		}
	})
	var rtts []time.Duration
	for i := uint32(1); i <= 10; i++ {
		pkt := makePacket(i, 64)
		pkt[4] = 0xEE
		mu.Lock()
		sendAt[i] = time.Now()
		mu.Unlock()
		if err := a.Send(pkt); err != nil {
			t.Fatalf("echo send: %v", err)
		}
		select {
		case t0 := <-echo:
			rtts = append(rtts, time.Since(t0))
		case <-time.After(20 * time.Second):
			t.Fatalf("echo %d not received", i)
		}
		time.Sleep(120 * time.Millisecond)
	}
	var sum, maxRTT time.Duration
	for _, r := range rtts {
		sum += r
		if r > maxRTT {
			maxRTT = r
		}
	}
	t.Logf("LIVE-MEASURE echo rtt: avg=%v max=%v n=%d", (sum / time.Duration(len(rtts))).Round(time.Millisecond), maxRTT.Round(time.Millisecond), len(rtts))

	const oneWayN = 200
	const pktSize = 32 * 1024
	baseA, _, _, _ := sinkB.snapshot()
	before := time.Now()
	for i := 0; i < oneWayN; i++ {
		if err := sendWithBackpressure(a, makePacket(uint32(1000+i), pktSize), time.Now().Add(10*time.Second)); err != nil {
			t.Fatalf("bulk send %d: %v", i, err)
		}
	}
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		total, _, _, _ := sinkB.snapshot()
		if total-baseA >= oneWayN {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	elapsed := time.Since(before)
	totalB, bytesB, dupesB, uniqueB := sinkB.snapshot()
	if totalB-baseA < oneWayN {
		t.Fatalf("one-way: got %d packets of %d", totalB-baseA, oneWayN)
	}
	rate := float64(bytesB) / elapsed.Seconds() / 1024
	t.Logf("LIVE-MEASURE one-way A->B: %d x %d B delivered=%d unique=%d dupes=%d elapsed=%v rate=%.1f KB/s (%.1f Mbit/s)",
		oneWayN, pktSize, totalB-baseA, uniqueB, dupesB, elapsed.Round(time.Millisecond), rate, rate*8/1024)

	const bidirN = 150
	var baseB int
	baseA, _, _, _ = sinkA.snapshot()
	baseB, _, _, _ = sinkB.snapshot()
	startBidir := time.Now()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < bidirN; i++ {
			if err := sendWithBackpressure(a, makePacket(uint32(5000+i), pktSize), time.Now().Add(30*time.Second)); err != nil {
				t.Errorf("bidir A send %d: %v", i, err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < bidirN; i++ {
			if err := sendWithBackpressure(b, makePacket(uint32(9000+i), pktSize), time.Now().Add(30*time.Second)); err != nil {
				t.Errorf("bidir B send %d: %v", i, err)
				return
			}
		}
	}()
	wg.Wait()
	deadline = time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		ta, _, _, _ := sinkA.snapshot()
		tb, _, _, _ := sinkB.snapshot()
		if ta-baseA >= bidirN && tb-baseB >= bidirN {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	bidirElapsed := time.Since(startBidir)
	ta, bytesA2, dupA, uniqA := sinkA.snapshot()
	tb, bytesB2, dupB, uniqB := sinkB.snapshot()
	totalA := bytesA2
	totalBytes := bytesB2
	_ = totalA
	_ = totalBytes
	if ta-baseA < bidirN || tb-baseB < bidirN {
		t.Fatalf("bidir incomplete: A got %d/%d, B got %d/%d", ta-baseA, bidirN, tb-baseB, bidirN)
	}
	bidirBytes := float64((bytesA2 + bytesB2))
	bidirRate := bidirBytes / bidirElapsed.Seconds() / 1024
	t.Logf("LIVE-MEASURE bidir A<->B: %d x %d B each way receivedA=%d receivedB=%d uniqA=%d uniqB=%d dupA=%d dupB=%d elapsed=%v combined=%.1f KB/s (%.1f Mbit/s)",
		bidirN, pktSize, ta-baseA, tb-baseB, uniqA, uniqB, dupA, dupB, bidirElapsed.Round(time.Millisecond), bidirRate, bidirRate*8/1024)
}

func TestLiveReconnect(t *testing.T) {
	room := liveRoom(t)
	a, _ := startConnected(t, room)
	defer a.Stop()
	b, _ := startConnected(t, room)
	defer b.Stop()
	sinkA, sinkB := newLiveSink(), newLiveSink()
	a.Receive(sinkA.handle)
	b.Receive(sinkB.handle)
	time.Sleep(600 * time.Millisecond)

	a.mu.Lock()
	conn := a.conn
	a.mu.Unlock()
	if conn == nil {
		t.Fatal("no live conn on A")
	}
	start := time.Now()
	_ = conn.Close()
	waitDisconnected(t, a, 5*time.Second)
	waitConnected(t, a, 45*time.Second)
	reconnect := time.Since(start)
	time.Sleep(800 * time.Millisecond)

	if err := a.Send(makePacket(1, 1024)); err != nil {
		t.Fatalf("send after reconnect: %v", err)
	}
	sinkB.waitFor(t, 1, 20*time.Second)
	if err := b.Send(makePacket(2, 1024)); err != nil {
		t.Fatalf("reverse send after reconnect: %v", err)
	}
	sinkA.waitFor(t, 1, 20*time.Second)
	t.Logf("LIVE-RECONNECT reconnect=%v reconnects=%d delivery_after=both", reconnect.Round(time.Millisecond), a.Stats().Reconnects)
}

func TestLiveReentry(t *testing.T) {
	room := liveRoom(t)
	b, _ := startConnected(t, room)
	defer b.Stop()
	sinkB := newLiveSink()
	b.Receive(sinkB.handle)
	a, _ := startConnected(t, room)
	time.Sleep(600 * time.Millisecond)
	if err := a.Send(makePacket(1, 512)); err != nil {
		t.Fatal(err)
	}
	sinkB.waitFor(t, 1, 20*time.Second)
	_ = a.Stop()
	time.Sleep(500 * time.Millisecond)

	a2, connect := startConnected(t, room)
	defer a2.Stop()
	sinkA := newLiveSink()
	a2.Receive(sinkA.handle)
	time.Sleep(800 * time.Millisecond)
	if err := a2.Send(makePacket(2, 512)); err != nil {
		t.Fatal(err)
	}
	sinkB.waitFor(t, 2, 20*time.Second)
	if err := b.Send(makePacket(3, 512)); err != nil {
		t.Fatal(err)
	}
	sinkA.waitFor(t, 1, 20*time.Second)
	t.Logf("LIVE-REENTRY rejoin_connect=%v delivery_after=both", connect.Round(time.Millisecond))
}

func TestLiveSoak(t *testing.T) {
	room := liveRoom(t)
	secs := 120
	if v := strings.TrimSpace(os.Getenv("KTALK_LIVE_SECONDS")); v != "" {
		if _, err := fmt.Sscanf(v, "%d", &secs); err != nil {
			t.Fatalf("KTALK_LIVE_SECONDS: %v", err)
		}
	}
	a, connectA := startConnected(t, room)
	defer a.Stop()
	b, connectB := startConnected(t, room)
	defer b.Stop()
	sinkA, sinkB := newLiveSink(), newLiveSink()
	a.Receive(sinkA.handle)
	b.Receive(sinkB.handle)
	time.Sleep(800 * time.Millisecond)
	start := time.Now()
	deadline := start.Add(time.Duration(secs) * time.Second)
	seq := uint32(1)
	sent := 0
	for time.Now().Before(deadline) {
		if err := a.Send(makePacket(seq, 512)); err != nil {
			t.Fatalf("soak A send: %v", err)
		}
		if err := b.Send(makePacket(seq, 512)); err != nil {
			t.Fatalf("soak B send: %v", err)
		}
		sent++
		seq++
		time.Sleep(2 * time.Second)
	}
	sinkB.waitFor(t, sent, 30*time.Second)
	sinkA.waitFor(t, sent, 30*time.Second)
	const burst = 20
	baseA, _, _, _ := sinkA.snapshot()
	baseB, _, _, _ := sinkB.snapshot()
	for i := 0; i < burst; i++ {
		if err := sendWithBackpressure(a, makePacket(uint32(50000+i), 32768), time.Now().Add(20*time.Second)); err != nil {
			t.Fatalf("soak final A: %v", err)
		}
		if err := sendWithBackpressure(b, makePacket(uint32(60000+i), 32768), time.Now().Add(20*time.Second)); err != nil {
			t.Fatalf("soak final B: %v", err)
		}
	}
	sinkA.waitFor(t, baseA+burst, 40*time.Second)
	sinkB.waitFor(t, baseB+burst, 40*time.Second)
	_, _, dupA, _ := sinkA.snapshot()
	_, _, dupB, _ := sinkB.snapshot()
	t.Logf("LIVE-SOAK duration=%v connectA=%v connectB=%v small_msgs_each_way=%d final_burst=%dx32KB each way dupA=%d dupB=%d reconnectsA=%d reconnectsB=%d",
		time.Since(start).Round(time.Second), connectA.Round(time.Millisecond), connectB.Round(time.Millisecond),
		sent, burst, dupA, dupB, a.Stats().Reconnects, b.Stats().Reconnects)
}

func TestLiveInterop(t *testing.T) {
	room := liveRoom(t)
	jsPath := os.Getenv("KTALK_LIVE_JS")
	jsPub := os.Getenv("KTALK_LIVE_PUBKEY")
	if jsPath == "" || jsPub == "" {
		t.Skip("KTALK_LIVE_JS / KTALK_LIVE_PUBKEY are not set: a signed ktalk JS transport is required")
	}
	pub, err := script.DecodePublicKeyHex(strings.TrimSpace(jsPub))
	if err != nil {
		t.Fatalf("pubkey: %v", err)
	}
	jsTr, err := script.New("ktalk", jsPath, pub, room, nil, transport.DefaultConfig())
	if err != nil {
		t.Fatalf("script.New: %v", err)
	}
	goTr, connectGo := startConnected(t, room)
	defer goTr.Stop()
	sinkGo, sinkJS := newLiveSink(), newLiveSink()
	goTr.Receive(sinkGo.handle)
	jsTr.Receive(sinkJS.handle)
	jsStart := time.Now()
	if err := jsTr.Start(); err != nil {
		t.Fatalf("js start: %v", err)
	}
	defer jsTr.Stop()
	waitConnected(t, jsTr, 60*time.Second)
	connectJS := time.Since(jsStart)
	time.Sleep(800 * time.Millisecond)
	t.Logf("LIVE-INTEROP connect: Go=%v JS=%v", connectGo.Round(time.Millisecond), connectJS.Round(time.Millisecond))

	if err := goTr.Send(makePacket(1, 512)); err != nil {
		t.Fatalf("go->js send: %v", err)
	}
	sinkJS.waitFor(t, 1, 20*time.Second)
	if err := jsTr.Send(makePacket(2, 512)); err != nil {
		t.Fatalf("js->go send: %v", err)
	}
	sinkGo.waitFor(t, 1, 20*time.Second)

	const interopN = 80
	const interopSize = 16 * 1024
	baseJS, _, _, _ := sinkJS.snapshot()
	baseGo, _, _, _ := sinkGo.snapshot()
	start := time.Now()
	for i := 0; i < interopN; i++ {
		if err := sendWithBackpressure(goTr, makePacket(uint32(100+i), interopSize), time.Now().Add(15*time.Second)); err != nil {
			t.Fatalf("go bulk %d: %v", i, err)
		}
	}
	sinkJS.waitFor(t, baseJS+interopN, 60*time.Second)
	for i := 0; i < interopN; i++ {
		if err := sendWithBackpressure(jsTr, makePacket(uint32(300+i), interopSize), time.Now().Add(15*time.Second)); err != nil {
			t.Fatalf("js bulk %d: %v", i, err)
		}
	}
	sinkGo.waitFor(t, baseGo+interopN, 60*time.Second)
	elapsed := time.Since(start)
	_, bytesJS, dupJS, uniqJS := sinkJS.snapshot()
	_, bytesGo, dupGo, uniqGo := sinkGo.snapshot()
	rate := float64(bytesJS+bytesGo) / elapsed.Seconds() / 1024
	t.Logf("LIVE-INTEROP bulk Go<->JS: %d x %d B each way bytesGo=%d bytesJS=%d uniqGo=%d uniqJS=%d dupGo=%d dupJS=%d elapsed=%v rate=%.1f KB/s",
		interopN, interopSize, bytesGo, bytesJS, uniqGo, uniqJS, dupGo, dupJS, elapsed.Round(time.Millisecond), rate)

	start = time.Now()
	if err := jsTr.Deliver("cookiesApplied", nil); err != nil {
		t.Fatalf("js deliver: %v", err)
	}
	waitDisconnected(t, jsTr, 10*time.Second)
	waitConnected(t, jsTr, 45*time.Second)
	reconnect := time.Since(start)
	time.Sleep(800 * time.Millisecond)
	if err := goTr.Send(makePacket(9, 512)); err != nil {
		t.Fatal(err)
	}
	sinkJS.waitFor(t, uniqJS+1, 20*time.Second)
	if err := jsTr.Send(makePacket(10, 512)); err != nil {
		t.Fatal(err)
	}
	sinkGo.waitFor(t, uniqGo+1, 20*time.Second)
	t.Logf("LIVE-INTEROP reconnect JS via cookiesApplied=%v delivery_after=both", reconnect.Round(time.Millisecond))
	_ = fmt.Sprint
}

func TestLiveInteropSoak(t *testing.T) {
	room := liveRoom(t)
	jsPath := os.Getenv("KTALK_LIVE_JS")
	jsPub := os.Getenv("KTALK_LIVE_PUBKEY")
	if jsPath == "" || jsPub == "" {
		t.Skip("KTALK_LIVE_JS / KTALK_LIVE_PUBKEY are not set: a signed ktalk JS transport is required")
	}
	secs := 120
	if v := strings.TrimSpace(os.Getenv("KTALK_LIVE_SECONDS")); v != "" {
		if _, err := fmt.Sscanf(v, "%d", &secs); err != nil {
			t.Fatalf("KTALK_LIVE_SECONDS: %v", err)
		}
	}
	pub, err := script.DecodePublicKeyHex(strings.TrimSpace(jsPub))
	if err != nil {
		t.Fatalf("pubkey: %v", err)
	}
	jsTr, err := script.New("ktalk", jsPath, pub, room, nil, transport.DefaultConfig())
	if err != nil {
		t.Fatalf("script.New: %v", err)
	}
	goTr, connectGo := startConnected(t, room)
	defer goTr.Stop()
	sinkGo, sinkJS := newLiveSink(), newLiveSink()
	goTr.Receive(sinkGo.handle)
	jsTr.Receive(sinkJS.handle)
	jsStart := time.Now()
	if err := jsTr.Start(); err != nil {
		t.Fatalf("js start: %v", err)
	}
	defer jsTr.Stop()
	waitConnected(t, jsTr, 60*time.Second)
	connectJS := time.Since(jsStart)
	time.Sleep(800 * time.Millisecond)
	start := time.Now()
	seq := uint32(1)
	sent := 0
	deadline := start.Add(time.Duration(secs) * time.Second)
	for time.Now().Before(deadline) {
		if err := goTr.Send(makePacket(seq, 512)); err != nil {
			t.Fatalf("interop soak go send: %v", err)
		}
		if err := jsTr.Send(makePacket(seq, 512)); err != nil {
			t.Fatalf("interop soak js send: %v", err)
		}
		sent++
		seq++
		time.Sleep(2 * time.Second)
	}
	sinkJS.waitFor(t, sent, 30*time.Second)
	sinkGo.waitFor(t, sent, 30*time.Second)
	const burst = 20
	baseGo, _, _, _ := sinkGo.snapshot()
	baseJS, _, _, _ := sinkJS.snapshot()
	for i := 0; i < burst; i++ {
		if err := sendWithBackpressure(goTr, makePacket(uint32(50000+i), 16384), time.Now().Add(20*time.Second)); err != nil {
			t.Fatalf("interop soak final go: %v", err)
		}
		if err := sendWithBackpressure(jsTr, makePacket(uint32(60000+i), 16384), time.Now().Add(20*time.Second)); err != nil {
			t.Fatalf("interop soak final js: %v", err)
		}
	}
	sinkJS.waitFor(t, baseJS+burst, 40*time.Second)
	sinkGo.waitFor(t, baseGo+burst, 40*time.Second)
	_, _, dupGo, _ := sinkGo.snapshot()
	_, _, dupJS, _ := sinkJS.snapshot()
	t.Logf("LIVE-INTEROP-SOAK duration=%v connectGo=%v connectJS=%v small_msgs_each_way=%d final_burst=%dx16KB each way dupGo=%d dupJS=%d",
		time.Since(start).Round(time.Second), connectGo.Round(time.Millisecond), connectJS.Round(time.Millisecond), sent, burst, dupGo, dupJS)
}
