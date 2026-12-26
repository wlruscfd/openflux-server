package transport

import (
	"sync"
	"testing"
	"time"
)

type pullOnlyLane struct {
	mu      sync.Mutex
	src     func(max int) [][]byte
	started bool
	pulled  int
}

func (l *pullOnlyLane) Start() error {
	l.mu.Lock()
	l.started = true
	l.mu.Unlock()
	return nil
}
func (l *pullOnlyLane) Stop() error { return nil }
func (l *pullOnlyLane) Send([]byte) error {
	return nil
}
func (l *pullOnlyLane) Receive(func([]byte)) {}
func (l *pullOnlyLane) IsConnected() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.started
}
func (l *pullOnlyLane) Stats() TransportStats { return TransportStats{} }
func (l *pullOnlyLane) SetFrameSource(src func(max int) [][]byte) {
	l.mu.Lock()
	l.src = src
	l.mu.Unlock()
}
func (l *pullOnlyLane) pull(max int) int {
	l.mu.Lock()
	src := l.src
	l.mu.Unlock()
	if src == nil {
		return 0
	}
	frames := src(max)
	l.mu.Lock()
	l.pulled += len(frames)
	l.mu.Unlock()
	return len(frames)
}

func TestStripedReliableIngressBackpressureAndDefaultLimit(t *testing.T) {
	const frames = 80
	const frameSize = 60_000
	frame := make([]byte, frameSize)

	t.Run("default keeps bounded queue and drops overflow", func(t *testing.T) {
		lane := &pullOnlyLane{}
		s := NewStripedTransport([]Transport{lane})
		if err := s.Start(); err != nil {
			t.Fatalf("start: %v", err)
		}
		defer s.Stop()
		for i := 0; i < frames; i++ {
			if err := s.Send(frame); err != nil {
				t.Fatalf("default send %d: %v", i, err)
			}
		}
		if s.ReliableIngress() {
			t.Fatal("default stripe ReliableIngress()=true, want false")
		}
		if s.dropped.Load() == 0 {
			t.Fatalf("default stripe dropped=%d, want overflow drop at bounded queue", s.dropped.Load())
		}
		for lane.pull(64) > 0 {
		}
	})

	t.Run("reliable waits for room and does not drop", func(t *testing.T) {
		lane := &pullOnlyLane{}
		s := NewStripedTransport([]Transport{lane})
		s.SetReliableIngress(true)
		if !s.ReliableIngress() {
			t.Fatal("reliable stripe ReliableIngress()=false, want true")
		}
		if err := s.Start(); err != nil {
			t.Fatalf("start: %v", err)
		}
		defer s.Stop()
		done := make(chan error, 1)
		go func() {
			for i := 0; i < frames; i++ {
				if err := s.Send(frame); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
		deadline := time.Now().Add(5 * time.Second)
		for {
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("reliable send: %v", err)
				}
				if s.dropped.Load() != 0 {
					t.Fatalf("reliable stripe dropped=%d, want 0", s.dropped.Load())
				}
				if lane.pulled == 0 {
					t.Fatal("reliable stripe did not transmit pulled frames")
				}
				return
			default:
			}
			lane.pull(64)
			if time.Now().After(deadline) {
				t.Fatal("reliable Send did not resume after draining queue")
			}
			time.Sleep(time.Millisecond)
		}
	})

	t.Run("reliable lane failure recovery resumes without drops", func(t *testing.T) {
		up := &pullOnlyLane{}
		recovering := &pullOnlyLane{}
		s := NewStripedTransport([]Transport{up, recovering})
		s.SetReliableIngress(true)
		if err := s.Start(); err != nil {
			t.Fatalf("start: %v", err)
		}
		defer s.Stop()
		done := make(chan error, 1)
		go func() {
			for i := 0; i < frames; i++ {
				if err := s.Send(frame); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
		// Nobody pulls initially: the bounded queue fills and reliable Send waits.
		time.Sleep(30 * time.Millisecond)
		select {
		case err := <-done:
			t.Fatalf("reliable Send finished while queue was still full: %v", err)
		default:
		}
		if s.dropped.Load() != 0 {
			t.Fatalf("reliable stripe dropped=%d while waiting, want 0", s.dropped.Load())
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("reliable Send after recovery: %v", err)
				}
				if s.dropped.Load() != 0 {
					t.Fatalf("reliable stripe dropped=%d after recovery, want 0", s.dropped.Load())
				}
				// Both lanes can continue pulling (the recovering lane is back).
				for i := 0; i < 4; i++ {
					up.pull(64)
					recovering.pull(64)
				}
				if up.pulled == 0 || recovering.pulled == 0 {
					t.Fatalf("lanes did not pull after recovery: up=%d recovering=%d", up.pulled, recovering.pulled)
				}
				return
			default:
			}
			recovering.pull(64)
			if time.Now().After(deadline) {
				t.Fatal("reliable Send did not resume after lane recovery")
			}
			time.Sleep(time.Millisecond)
		}
	})
}
