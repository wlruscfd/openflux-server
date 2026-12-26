package dion

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

type echoDiagResult struct {
	variant       string
	round         int
	sent          int
	clientSendEr  int
	exitRx        int
	exitRxUnique  int
	exitBad       int
	echoAttempts  int64
	echoErrors    int64
	echoErrKinds  string
	clientRx      int
	clientUnique  int
	clientBad     int
	clientMissing int
}

func runEchoDiag(t *testing.T, guests int, variant string, round, rounds, payloadSize int, waitEcho time.Duration) echoDiagResult {
	t.Helper()
	res := echoDiagResult{variant: variant, round: round, sent: rounds}
	mock := startMockDion(t, nil)
	exitMulti, exitBatched, exitLanes := newGuestSide(t, mock, guests, true)
	clientMulti, clientBatched, clientLanes := newGuestSide(t, mock, guests, false)
	defer func() {
		_ = clientBatched.Stop()
		_ = exitBatched.Stop()
	}()
	pool := make([][]byte, rounds)
	want := make(map[uint32][]byte, rounds)
	for i := 0; i < rounds; i++ {
		pool[i] = incompressiblePayload(i, payloadSize)
		want[uint32(i)] = pool[i]
	}
	var exitMu sync.Mutex
	exitSeen := make(map[uint32]int)
	var echoErrKinds sync.Map
	var echoAttempts, echoErrors atomic.Int64
	exitBatched.Receive(func(p []byte) {
		if len(p) < 4 {
			exitMu.Lock()
			res.exitBad++
			exitMu.Unlock()
			return
		}
		idx := binary.BigEndian.Uint32(p[:4])
		exitMu.Lock()
		if w, ok := want[idx]; !ok || !bytes.Equal(w, p) {
			res.exitBad++
		} else {
			exitSeen[idx]++
		}
		res.exitRx++
		exitMu.Unlock()
		cp := append([]byte(nil), p...)
		echoAttempts.Add(1)
		var err error
		if variant == "retry" {
			err = sendWithBackpressure(exitBatched, cp, 8*time.Second)
		} else {
			err = exitBatched.Send(cp)
		}
		if err != nil {
			echoErrors.Add(1)
			key := "other"
			switch {
			case strings.Contains(err.Error(), "queue full"):
				key = "batch_queue_full"
			case strings.Contains(err.Error(), "not running"):
				key = "not_running"
			case strings.Contains(err.Error(), "stopped"):
				key = "stopped"
			default:
				key = err.Error()
			}
			echoErrKinds.Store(key, true)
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

	var gotMu sync.Mutex
	clientSeen := make(map[uint32]int)
	clientCh := make(chan []byte, rounds*2)
	clientBatched.Receive(func(p []byte) {
		select {
		case clientCh <- append([]byte(nil), p...):
		default:
		}
	})
	stop := make(chan struct{})
	var rwg sync.WaitGroup
	rwg.Add(1)
	go func() {
		defer rwg.Done()
		for {
			select {
			case p := <-clientCh:
				gotMu.Lock()
				if len(p) < 4 {
					res.clientBad++
					gotMu.Unlock()
					continue
				}
				idx := binary.BigEndian.Uint32(p[:4])
				if w, ok := want[idx]; !ok || !bytes.Equal(w, p) {
					res.clientBad++
				} else {
					clientSeen[idx]++
				}
				res.clientRx++
				gotMu.Unlock()
			case <-stop:
				return
			}
		}
	}()
	var wg sync.WaitGroup
	for _, p := range pool {
		wg.Add(1)
		go func(p []byte) {
			defer wg.Done()
			if err := sendWithBackpressure(clientBatched, p, 15*time.Second); err != nil {
				res.clientSendEr++
			}
		}(p)
	}
	wg.Wait()
	deadline := time.Now().Add(waitEcho)
	for time.Now().Before(deadline) {
		gotMu.Lock()
		n := res.clientRx
		gotMu.Unlock()
		exitMu.Lock()
		en := res.exitRx
		exitMu.Unlock()
		if n >= rounds && en >= rounds {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond)
	close(stop)
	rwg.Wait()
	exitMu.Lock()
	res.exitRx = len(exitSeen) + res.exitBad // recompute from unique + bad
	res.exitRxUnique = len(exitSeen)
	exitMu.Unlock()
	gotMu.Lock()
	res.clientUnique = len(clientSeen)
	gotMu.Unlock()
	// restore total received count from seen sums for accuracy
	gotMu.Lock()
	totalClient := 0
	for _, n := range clientSeen {
		totalClient += n
	}
	res.clientRx = totalClient + res.clientBad
	gotMu.Unlock()
	exitMu.Lock()
	totalExit := 0
	for _, n := range exitSeen {
		totalExit += n
	}
	res.exitRx = totalExit + res.exitBad
	exitMu.Unlock()
	res.clientMissing = rounds - res.clientUnique
	res.echoAttempts = echoAttempts.Load()
	res.echoErrors = echoErrors.Load()
	var kinds []string
	echoErrKinds.Range(func(k, v any) bool {
		kinds = append(kinds, k.(string))
		return true
	})
	res.echoErrKinds = strings.Join(kinds, ",")
	// Keep lane stats alive long enough for any late stripes before cleanup.
	_ = clientMulti
	_ = exitMulti
	_ = exitLanes
	return res
}

func TestOldGuestEchoLossDiagnosis(t *testing.T) {
	if os.Getenv("OPENFLUX_OLD_ECHO_DIAG") == "" {
		t.Skip("OPENFLUX_OLD_ECHO_DIAG is not set")
	}
	if os.Getenv("OPENFLUX_OLD_ECHO_STRIPE_LOG") != "" {
		var logMu sync.Mutex
		var lines []string
		utils.SetLogSink(func(line string) {
			if strings.Contains(line, "[STRIPE] farWatches=") || strings.Contains(line, "[BATCH] send error") {
				logMu.Lock()
				lines = append(lines, line)
				logMu.Unlock()
			}
		})
		utils.SetLevel(utils.LevelPackets)
		defer func() {
			utils.SetLogSink(nil)
			utils.SetLevel(utils.LevelOff)
			logMu.Lock()
			for _, line := range lines {
				t.Logf("OLD_ECHO_STRIPE_LOG %s", strings.TrimSpace(line))
			}
			logMu.Unlock()
		}()
	}
	guests := 4
	if v := os.Getenv("OPENFLUX_OLD_ECHO_GUESTS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 1 && n <= 4 {
			guests = n
		}
	}
	repeats := 3
	if v := os.Getenv("OPENFLUX_OLD_ECHO_REPEATS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			repeats = n
		}
	}
	rounds := 256
	payloadSize := 4040
	if v := os.Getenv("OPENFLUX_OLD_ECHO_ROUNDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			rounds = n
		}
	}
	variants := []string{"old_burst_echo_ignore_error", "old_burst_echo_backpressure"}
	if v := os.Getenv("OPENFLUX_OLD_ECHO_VARIANTS"); v != "" {
		variants = strings.Split(v, ",")
	}
	for _, variant := range variants {
		for r := 1; r <= repeats; r++ {
			res := runEchoDiag(t, guests, variant, r, rounds, payloadSize, 8*time.Second)
			t.Logf("OLD_ECHO_DIAG variant=%s guests=%d round=%d sent=%d client_send_errors=%d exit_rx=%d unique=%d exit_bad=%d echo_attempts=%d echo_errors=%d echo_err_kinds=%s client_rx=%d unique=%d bad=%d missing=%d",
				res.variant, guests, res.round, res.sent, res.clientSendEr, res.exitRx, res.exitRxUnique, res.exitBad, res.echoAttempts, res.echoErrors, res.echoErrKinds, res.clientRx, res.clientUnique, res.clientBad, res.clientMissing)
			if res.exitRxUnique != rounds || res.clientUnique != rounds {
				t.Errorf("variant=%s round=%d incomplete: exit_rx=%d/%d client_rx=%d/%d echo_errors=%d kinds=%s", res.variant, res.round, res.exitRxUnique, rounds, res.clientUnique, rounds, res.echoErrors, res.echoErrKinds)
			}
			if res.exitBad > 0 || res.clientBad > 0 {
				t.Errorf("variant=%s round=%d integrity errors exit_bad=%d client_bad=%d", res.variant, res.round, res.exitBad, res.clientBad)
			}
		}
	}
}

var _ = errors.New
var _ = fmt.Sprintf
var _ transport.Transport
