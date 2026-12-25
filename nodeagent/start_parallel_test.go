package nodeagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

type stubTransport struct {
	stopped atomic.Int32
}

func (s *stubTransport) Start() error                    { return nil }
func (s *stubTransport) Stop() error                     { s.stopped.Add(1); return nil }
func (s *stubTransport) Send([]byte) error               { return nil }
func (s *stubTransport) Receive(func([]byte))            {}
func (s *stubTransport) IsConnected() bool               { return true }
func (s *stubTransport) Stats() transport.TransportStats { return transport.TransportStats{} }

type keyFeed struct {
	mu   sync.Mutex
	keys []RemoteKey
}

func (f *keyFeed) set(keys []RemoteKey) {
	f.mu.Lock()
	f.keys = append([]RemoteKey(nil), keys...)
	f.mu.Unlock()
}

func (f *keyFeed) get() []RemoteKey {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]RemoteKey(nil), f.keys...)
}

func stubControlServer(t *testing.T, feed *keyFeed) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/nodes/keys":
			_ = json.NewEncoder(w).Encode(feed.get())
		case "/v1/nodes/relay-keys":
			_, _ = w.Write([]byte("[]"))
		case "/v1/nodes/cookies":
			_, _ = w.Write([]byte("[]"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func stubOrchestrator(srv *httptest.Server) *Orchestrator {
	return NewOrchestrator(Config{
		ControlURL:   srv.URL,
		NodeToken:    "test-node",
		PollInterval: time.Hour,
		ExitMode:     0,
	})
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func (o *Orchestrator) workerSnapshot() map[string]*worker {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make(map[string]*worker, len(o.workers))
	for id, w := range o.workers {
		out[id] = w
	}
	return out
}

func (o *Orchestrator) startingCount() int {
	o.startMu.Lock()
	defer o.startMu.Unlock()
	return len(o.starting)
}

func TestReconcileStartsKeysInParallelWithinProviderLimits(t *testing.T) {
	transports := []string{"mts", "telemost", "yandex", "boards", "mailru", "cupsonline", "dion", "ktalk"}
	const keyCount = 40
	const startDelay = 200 * time.Millisecond
	var keys []RemoteKey
	for i := 0; i < keyCount; i++ {
		keys = append(keys, RemoteKey{ID: fmt.Sprintf("k%02d", i), Transport: transports[i%len(transports)], DocURL: "x"})
	}
	feed := &keyFeed{}
	feed.set(keys)
	srv := stubControlServer(t, feed)
	o := stubOrchestrator(srv)

	var active, maxActive atomic.Int32
	var perProvider sync.Map
	var maxPerProvider atomic.Int32
	var starts atomic.Int32
	o.startFn = func(k RemoteKey) (*worker, error) {
		starts.Add(1)
		n := active.Add(1)
		for {
			cur := maxActive.Load()
			if n <= cur || maxActive.CompareAndSwap(cur, n) {
				break
			}
		}
		v, _ := perProvider.LoadOrStore(k.Transport, new(atomic.Int32))
		pn := v.(*atomic.Int32).Add(1)
		for {
			cur := maxPerProvider.Load()
			if pn <= cur || maxPerProvider.CompareAndSwap(cur, pn) {
				break
			}
		}
		time.Sleep(startDelay)
		active.Add(-1)
		v.(*atomic.Int32).Add(-1)
		return &worker{trans: &stubTransport{}, portIdx: -1, transportName: k.Transport, docURL: k.DocURL}, nil
	}

	serialBaseline := time.Duration(keyCount-1)*workerStartStagger + time.Duration(keyCount)*startDelay
	started := time.Now()
	o.reconcile(context.Background())
	waitFor(t, 15*time.Second, "all keys started", func() bool { return len(o.workerSnapshot()) == keyCount })
	elapsed := time.Since(started)
	t.Logf("cold start: %d keys in %s (serial baseline %s, speedup x%.1f), max parallel=%d, max per provider=%d",
		keyCount, elapsed.Round(time.Millisecond), serialBaseline.Round(time.Millisecond),
		float64(serialBaseline)/float64(elapsed), maxActive.Load(), maxPerProvider.Load())

	if starts.Load() != keyCount {
		t.Fatalf("startFn called %d times, want %d", starts.Load(), keyCount)
	}
	if maxActive.Load() > workerStartConcurrency {
		t.Fatalf("global parallelism reached %d, limit is %d", maxActive.Load(), workerStartConcurrency)
	}
	if maxPerProvider.Load() > workerStartPerProvider {
		t.Fatalf("one provider had %d starts at once, limit is %d", maxPerProvider.Load(), workerStartPerProvider)
	}
	if maxActive.Load() < 2 {
		t.Fatalf("keys did not start in parallel: max concurrency %d", maxActive.Load())
	}
	if elapsed > serialBaseline/2 {
		t.Fatalf("parallel cold start took %s, serial baseline is %s", elapsed, serialBaseline)
	}
	if o.startingCount() != 0 {
		t.Fatalf("still %d starts marked in flight", o.startingCount())
	}
}

func TestReconcileHungStartDoesNotDelayHealthyKeys(t *testing.T) {
	feed := &keyFeed{}
	feed.set([]RemoteKey{
		{ID: "a-hung", Transport: "mts", DocURL: "x"},
		{ID: "b-ok-1", Transport: "telemost", DocURL: "x"},
		{ID: "b-ok-2", Transport: "telemost", DocURL: "x"},
		{ID: "c-ok-3", Transport: "yandex", DocURL: "x"},
	})
	srv := stubControlServer(t, feed)
	o := stubOrchestrator(srv)
	release := make(chan struct{})
	hungReturned := make(chan *stubTransport, 1)
	o.startFn = func(k RemoteKey) (*worker, error) {
		st := &stubTransport{}
		if k.ID == "a-hung" {
			<-release
			hungReturned <- st
		}
		return &worker{trans: st, portIdx: -1, transportName: k.Transport, docURL: k.DocURL}, nil
	}
	started := time.Now()
	o.reconcile(context.Background())
	waitFor(t, 2*time.Second, "healthy keys to start while one is hung", func() bool {
		ws := o.workerSnapshot()
		return ws["b-ok-1"] != nil && ws["b-ok-2"] != nil && ws["c-ok-3"] != nil
	})
	if _, hung := o.workerSnapshot()["a-hung"]; hung {
		t.Fatal("hung key is in workers before its start finished")
	}
	if time.Since(started) > time.Second {
		t.Fatalf("healthy keys waited %s behind the hung start", time.Since(started))
	}
	close(release)
	st := <-hungReturned
	waitFor(t, 2*time.Second, "hung key to finish", func() bool { return o.workerSnapshot()["a-hung"] != nil })
	if st.stopped.Load() != 0 {
		t.Fatal("finished hung key was stopped")
	}
}

func TestReconcileStartTimeoutFreesSlotAndLateWorkerIsStopped(t *testing.T) {
	feed := &keyFeed{}
	feed.set([]RemoteKey{
		{ID: "a-hung", Transport: "mts", DocURL: "x"},
		{ID: "b-ok", Transport: "yandex", DocURL: "x"},
	})
	srv := stubControlServer(t, feed)
	o := stubOrchestrator(srv)
	o.startTimeout = 150 * time.Millisecond
	release := make(chan struct{})
	late := make(chan *stubTransport, 1)
	var latePort atomic.Int32
	var otherPort atomic.Int32
	o.startFn = func(k RemoteKey) (*worker, error) {
		idx, _, _, ok := o.ports.alloc()
		if !ok {
			return nil, errors.New("no port range capacity left on this node")
		}
		st := &stubTransport{}
		if k.ID == "a-hung" {
			latePort.Store(int32(idx))
			<-release
			late <- st
		} else {
			otherPort.Store(int32(idx))
		}
		return &worker{trans: st, portIdx: idx, transportName: k.Transport, docURL: k.DocURL}, nil
	}
	o.reconcile(context.Background())
	waitFor(t, 2*time.Second, "healthy key started", func() bool { return o.workerSnapshot()["b-ok"] != nil })
	waitFor(t, 2*time.Second, "hung attempt timed out", func() bool {
		o.startMu.Lock()
		defer o.startMu.Unlock()
		_, stillStarting := o.starting["a-hung"]
		until, backedOff := o.startRetryAt["a-hung"]
		return !stillStarting && backedOff && time.Now().Before(until)
	})
	close(release)
	st := <-late
	waitFor(t, 2*time.Second, "late worker stopped", func() bool { return st.stopped.Load() == 1 })
	probe, _, _, ok := o.ports.alloc()
	if !ok {
		t.Fatal("port allocator unexpectedly empty")
	}
	if int32(probe) != latePort.Load() {
		t.Fatalf("port range of the late worker (%d) was not released: got %d", latePort.Load(), probe)
	}
	if int32(probe) == otherPort.Load() {
		t.Fatalf("running worker lost its port range %d", otherPort.Load())
	}
	o.ports.release(probe)
}

func TestReconcileFailureBacksOffThenRetrySucceeds(t *testing.T) {
	feed := &keyFeed{}
	feed.set([]RemoteKey{
		{ID: "a-fail", Transport: "mts", DocURL: "x"},
		{ID: "b-ok", Transport: "yandex", DocURL: "x"},
	})
	srv := stubControlServer(t, feed)
	o := stubOrchestrator(srv)
	var failCalls, okCalls atomic.Int32
	var fail atomic.Bool
	fail.Store(true)
	o.startFn = func(k RemoteKey) (*worker, error) {
		if k.ID == "a-fail" {
			failCalls.Add(1)
			if fail.Load() {
				return nil, errors.New("provider refused")
			}
		} else {
			okCalls.Add(1)
		}
		return &worker{trans: &stubTransport{}, portIdx: -1, transportName: k.Transport, docURL: k.DocURL}, nil
	}
	o.reconcile(context.Background())
	waitFor(t, 2*time.Second, "failed key recorded", func() bool {
		o.startMu.Lock()
		defer o.startMu.Unlock()
		return o.startRetryAt["a-fail"].After(time.Now()) && len(o.starting) == 0
	})
	waitFor(t, 2*time.Second, "healthy key started", func() bool { return o.workerSnapshot()["b-ok"] != nil })
	if failCalls.Load() != 1 || okCalls.Load() != 1 {
		t.Fatalf("first reconcile: failCalls=%d okCalls=%d", failCalls.Load(), okCalls.Load())
	}

	o.reconcile(context.Background())
	time.Sleep(50 * time.Millisecond)
	if failCalls.Load() != 1 {
		t.Fatalf("key in backoff was retried immediately: failCalls=%d", failCalls.Load())
	}
	if okCalls.Load() != 1 {
		t.Fatalf("healthy key was started again: okCalls=%d", okCalls.Load())
	}

	o.startMu.Lock()
	o.startRetryAt["a-fail"] = time.Now().Add(-time.Second)
	o.startMu.Unlock()
	fail.Store(false)
	o.reconcile(context.Background())
	waitFor(t, 2*time.Second, "retry after backoff to succeed", func() bool { return o.workerSnapshot()["a-fail"] != nil })
	if failCalls.Load() != 2 {
		t.Fatalf("after backoff failCalls=%d, want 2", failCalls.Load())
	}
	o.startMu.Lock()
	_, stillBackedOff := o.startRetryAt["a-fail"]
	o.startMu.Unlock()
	if stillBackedOff {
		t.Fatal("backoff was not cleared after a successful retry")
	}

	o.reconcile(context.Background())
	time.Sleep(50 * time.Millisecond)
	if failCalls.Load() != 2 || okCalls.Load() != 1 {
		t.Fatalf("repeat reconcile restarted running keys: failCalls=%d okCalls=%d", failCalls.Load(), okCalls.Load())
	}
}

func TestReconcileDeduplicatesInFlightAndRepeatedReconcile(t *testing.T) {
	feed := &keyFeed{}
	feed.set([]RemoteKey{{ID: "slow", Transport: "mts", DocURL: "x"}})
	srv := stubControlServer(t, feed)
	o := stubOrchestrator(srv)
	release := make(chan struct{})
	var calls atomic.Int32
	o.startFn = func(k RemoteKey) (*worker, error) {
		calls.Add(1)
		<-release
		return &worker{trans: &stubTransport{}, portIdx: -1, transportName: k.Transport, docURL: k.DocURL}, nil
	}
	o.reconcile(context.Background())
	waitFor(t, time.Second, "start in flight", func() bool { return o.startingCount() == 1 })
	for i := 0; i < 5; i++ {
		o.reconcile(context.Background())
	}
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			o.reconcile(context.Background())
		}()
	}
	wg.Wait()
	time.Sleep(50 * time.Millisecond)
	if calls.Load() != 1 {
		t.Fatalf("startFn called %d times for one key across repeated reconciles", calls.Load())
	}
	close(release)
	waitFor(t, 2*time.Second, "worker registered", func() bool { return o.workerSnapshot()["slow"] != nil })
	o.reconcile(context.Background())
	time.Sleep(50 * time.Millisecond)
	if calls.Load() != 1 {
		t.Fatalf("running key was started again: calls=%d", calls.Load())
	}
	if len(o.workerSnapshot()) != 1 {
		t.Fatalf("unexpected worker count %d", len(o.workerSnapshot()))
	}
}

func TestReconcileRemovalCancelsInFlightStartAndReleasesPort(t *testing.T) {
	feed := &keyFeed{}
	feed.set([]RemoteKey{
		{ID: "keep", Transport: "yandex", DocURL: "x"},
		{ID: "removed", Transport: "mts", DocURL: "x"},
	})
	srv := stubControlServer(t, feed)
	o := stubOrchestrator(srv)
	release := make(chan struct{})
	late := make(chan *stubTransport, 1)
	var removedPort atomic.Int32
	o.startFn = func(k RemoteKey) (*worker, error) {
		st := &stubTransport{}
		idx := -1
		if k.ID == "removed" {
			i, _, _, ok := o.ports.alloc()
			if !ok {
				return nil, errors.New("no port range capacity left on this node")
			}
			idx = i
			removedPort.Store(int32(i))
			<-release
			late <- st
		}
		return &worker{trans: st, portIdx: idx, transportName: k.Transport, docURL: k.DocURL}, nil
	}
	o.reconcile(context.Background())
	waitFor(t, 2*time.Second, "removed key start in flight", func() bool {
		o.startMu.Lock()
		defer o.startMu.Unlock()
		_, ok := o.starting["removed"]
		return ok
	})
	feed.set([]RemoteKey{{ID: "keep", Transport: "yandex", DocURL: "x"}})
	o.reconcile(context.Background())
	waitFor(t, 2*time.Second, "in-flight start cancelled", func() bool { return o.startingCount() == 0 })
	close(release)
	st := <-late
	waitFor(t, 2*time.Second, "late worker stopped", func() bool { return st.stopped.Load() == 1 })
	if _, exists := o.workerSnapshot()["removed"]; exists {
		t.Fatal("removed key was registered after deletion")
	}
	probe, _, _, ok := o.ports.alloc()
	if !ok {
		t.Fatal("port allocator unexpectedly empty")
	}
	if int32(probe) != removedPort.Load() {
		t.Fatalf("port range %d of the cancelled key was not released, got %d", removedPort.Load(), probe)
	}
	o.ports.release(probe)
}

func TestReconcileDriftRestartsWorkerExactlyOnce(t *testing.T) {
	feed := &keyFeed{}
	feed.set([]RemoteKey{{ID: "k", Transport: "yandex", DocURL: "doc-a"}})
	srv := stubControlServer(t, feed)
	o := stubOrchestrator(srv)
	var calls atomic.Int32
	var mu sync.Mutex
	var transports []*stubTransport
	o.startFn = func(k RemoteKey) (*worker, error) {
		calls.Add(1)
		st := &stubTransport{}
		mu.Lock()
		transports = append(transports, st)
		mu.Unlock()
		return &worker{trans: st, portIdx: -1, transportName: k.Transport, docURL: k.DocURL}, nil
	}
	o.reconcile(context.Background())
	waitFor(t, 2*time.Second, "first worker", func() bool { return o.workerSnapshot()["k"] != nil })
	if got := o.workerSnapshot()["k"].docURL; got != "doc-a" {
		t.Fatalf("worker docURL=%q", got)
	}

	feed.set([]RemoteKey{{ID: "k", Transport: "yandex", DocURL: "doc-b"}})
	o.reconcile(context.Background())
	waitFor(t, 2*time.Second, "drifted worker restarted", func() bool {
		w := o.workerSnapshot()["k"]
		return w != nil && w.docURL == "doc-b"
	})
	time.Sleep(100 * time.Millisecond)
	if calls.Load() != 2 {
		t.Fatalf("drift started %d times total, want 2 (no duplicate start)", calls.Load())
	}
	mu.Lock()
	first := transports[0]
	mu.Unlock()
	if first.stopped.Load() != 1 {
		t.Fatalf("old worker stopped %d times, want 1", first.stopped.Load())
	}
	if len(o.workerSnapshot()) != 1 {
		t.Fatalf("unexpected worker count %d", len(o.workerSnapshot()))
	}
}

func TestReconcileDriftDuringStartCancelsOldAndStartsNewOnce(t *testing.T) {
	feed := &keyFeed{}
	feed.set([]RemoteKey{{ID: "k", Transport: "yandex", DocURL: "doc-a"}})
	srv := stubControlServer(t, feed)
	o := stubOrchestrator(srv)
	release := make(chan struct{})
	var calls atomic.Int32
	var old *stubTransport
	var oldPort atomic.Int32
	var mu sync.Mutex
	o.startFn = func(k RemoteKey) (*worker, error) {
		n := calls.Add(1)
		st := &stubTransport{}
		idx := -1
		if n == 1 {
			i, _, _, ok := o.ports.alloc()
			if !ok {
				return nil, errors.New("no port range capacity left on this node")
			}
			idx = i
			oldPort.Store(int32(i))
			mu.Lock()
			old = st
			mu.Unlock()
			<-release
		}
		return &worker{trans: st, portIdx: idx, transportName: k.Transport, docURL: k.DocURL}, nil
	}
	o.reconcile(context.Background())
	waitFor(t, 2*time.Second, "first attempt in flight", func() bool { return o.startingCount() == 1 && calls.Load() == 1 })

	feed.set([]RemoteKey{{ID: "k", Transport: "yandex", DocURL: "doc-b"}})
	o.reconcile(context.Background())
	waitFor(t, 2*time.Second, "new config registered", func() bool {
		w := o.workerSnapshot()["k"]
		return w != nil && w.docURL == "doc-b"
	})
	close(release)
	mu.Lock()
	oldSt := old
	mu.Unlock()
	waitFor(t, 2*time.Second, "old attempt worker stopped", func() bool { return oldSt.stopped.Load() == 1 })
	if _, exists := o.workerSnapshot()["k"]; !exists {
		t.Fatal("new worker disappeared")
	}
	if calls.Load() != 2 {
		t.Fatalf("starts=%d, want exactly 2 (old + new)", calls.Load())
	}
	probe, _, _, ok := o.ports.alloc()
	if !ok {
		t.Fatal("port allocator unexpectedly empty")
	}
	if int32(probe) != oldPort.Load() {
		t.Fatalf("cancelled attempt kept port range %d, got %d", oldPort.Load(), probe)
	}
	o.ports.release(probe)
}

func TestReconcileProviderPacingKeepsLimitsWhileProvidersRunInParallel(t *testing.T) {
	feed := &keyFeed{}
	var keys []RemoteKey
	for i := 0; i < 6; i++ {
		keys = append(keys, RemoteKey{ID: fmt.Sprintf("a%02d", i), Transport: "mts", DocURL: "x"})
	}
	for i := 0; i < 4; i++ {
		keys = append(keys, RemoteKey{ID: fmt.Sprintf("b%02d", i), Transport: "yandex", DocURL: "x"})
	}
	feed.set(keys)
	srv := stubControlServer(t, feed)
	o := stubOrchestrator(srv)
	var mu sync.Mutex
	launches := map[string][]time.Time{}
	o.startFn = func(k RemoteKey) (*worker, error) {
		mu.Lock()
		launches[k.Transport] = append(launches[k.Transport], time.Now())
		mu.Unlock()
		return &worker{trans: &stubTransport{}, portIdx: -1, transportName: k.Transport, docURL: k.DocURL}, nil
	}
	o.reconcile(context.Background())
	waitFor(t, 3*time.Second, "all keys started", func() bool { return len(o.workerSnapshot()) == len(keys) })
	mu.Lock()
	defer mu.Unlock()
	mts := launches["mts"]
	yan := launches["yandex"]
	if len(mts) != 6 || len(yan) != 4 {
		t.Fatalf("launch counts mts=%d yandex=%d", len(mts), len(yan))
	}
	for i := 1; i < len(mts); i++ {
		gap := mts[i].Sub(mts[i-1])
		if gap < 100*time.Millisecond {
			t.Fatalf("mts launches %d and %d are only %s apart (stagger %s)", i-1, i, gap, workerStartStagger)
		}
	}
	firstGap := mts[0].Sub(yan[0])
	if firstGap < 0 {
		firstGap = -firstGap
	}
	if firstGap > 100*time.Millisecond {
		t.Fatalf("providers did not start in parallel: first launches differ by %s", firstGap)
	}
}

func TestReconcileCanceledContextStartsNothing(t *testing.T) {
	feed := &keyFeed{}
	feed.set([]RemoteKey{
		{ID: "a", Transport: "mts", DocURL: "x"},
		{ID: "b", Transport: "yandex", DocURL: "x"},
	})
	srv := stubControlServer(t, feed)
	o := stubOrchestrator(srv)
	var calls atomic.Int32
	o.startFn = func(k RemoteKey) (*worker, error) {
		calls.Add(1)
		return &worker{trans: &stubTransport{}, portIdx: -1, transportName: k.Transport, docURL: k.DocURL}, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	o.reconcile(ctx)
	time.Sleep(100 * time.Millisecond)
	if calls.Load() != 0 {
		t.Fatalf("cancelled context still started %d keys", calls.Load())
	}
	if len(o.workerSnapshot()) != 0 || o.startingCount() != 0 {
		t.Fatalf("cancelled context left workers=%d starting=%d", len(o.workerSnapshot()), o.startingCount())
	}
}

func TestColdStartScale205Synthetic(t *testing.T) {
	if testing.Short() {
		t.Skip("scale test")
	}
	type spec struct {
		transport string
		count     int
		delay     time.Duration
	}
	fleet := []spec{
		{"mts", 70, 50 * time.Millisecond},
		{"telemost", 47, 300 * time.Millisecond},
		{"cupsonline", 19, 800 * time.Millisecond},
		{"yandex", 16, 100 * time.Millisecond},
		{"boards", 34, 200 * time.Millisecond},
		{"bitrix", 10, 400 * time.Millisecond},
		{"pruffme", 5, 400 * time.Millisecond},
		{"dion", 2, 600 * time.Millisecond},
		{"ktalk", 2, 600 * time.Millisecond},
	}
	total := 0
	for _, s := range fleet {
		total += s.count
	}
	if total != 205 {
		t.Fatalf("fleet size %d, want 205", total)
	}
	delays := map[string]time.Duration{}
	var keys []RemoteKey
	for _, s := range fleet {
		delays[s.transport] = s.delay
		for i := 0; i < s.count; i++ {
			keys = append(keys, RemoteKey{ID: fmt.Sprintf("%s-%03d", s.transport, i), Transport: s.transport, DocURL: "x"})
		}
	}
	feed := &keyFeed{}
	feed.set(keys)
	srv := stubControlServer(t, feed)
	o := stubOrchestrator(srv)
	var active, maxActive, maxPerProvider atomic.Int32
	var perProvider sync.Map
	o.startFn = func(k RemoteKey) (*worker, error) {
		n := active.Add(1)
		for {
			cur := maxActive.Load()
			if n <= cur || maxActive.CompareAndSwap(cur, n) {
				break
			}
		}
		v, _ := perProvider.LoadOrStore(k.Transport, new(atomic.Int32))
		pn := v.(*atomic.Int32).Add(1)
		for {
			cur := maxPerProvider.Load()
			if pn <= cur || maxPerProvider.CompareAndSwap(cur, pn) {
				break
			}
		}
		time.Sleep(delays[k.Transport])
		active.Add(-1)
		v.(*atomic.Int32).Add(-1)
		return &worker{trans: &stubTransport{}, portIdx: -1, transportName: k.Transport, docURL: k.DocURL}, nil
	}
	var serialBaseline time.Duration
	for _, k := range keys {
		serialBaseline += delays[k.Transport]
	}
	serialBaseline += time.Duration(len(keys)-1) * workerStartStagger

	started := time.Now()
	o.reconcile(context.Background())
	reconcileReturned := time.Since(started)
	var firstReady time.Duration
	deadline := time.Now().Add(45 * time.Second)
	for len(o.workerSnapshot()) < len(keys) && time.Now().Before(deadline) {
		if firstReady == 0 && len(o.workerSnapshot()) > 0 {
			firstReady = time.Since(started)
		}
		time.Sleep(2 * time.Millisecond)
	}
	allReady := time.Since(started)
	got := len(o.workerSnapshot())
	if got != len(keys) {
		t.Fatalf("only %d of %d keys ready after %s", got, len(keys), allReady)
	}
	t.Logf("SYNTH205 keys=%d reconcile_return=%s first_ready=%s last_ready=%s serial_baseline=%s speedup=x%.1f max_parallel=%d max_per_provider=%d",
		len(keys), reconcileReturned.Round(time.Millisecond), firstReady.Round(time.Millisecond), allReady.Round(time.Millisecond),
		serialBaseline.Round(time.Millisecond), float64(serialBaseline)/float64(allReady), maxActive.Load(), maxPerProvider.Load())
	if maxActive.Load() > workerStartConcurrency {
		t.Fatalf("max parallel %d exceeds %d", maxActive.Load(), workerStartConcurrency)
	}
	if maxPerProvider.Load() > workerStartPerProvider {
		t.Fatalf("max per provider %d exceeds %d", maxPerProvider.Load(), workerStartPerProvider)
	}
	if allReady >= serialBaseline {
		t.Fatalf("parallel cold start %s is not faster than serial baseline %s", allReady, serialBaseline)
	}
	if firstReady > 2*time.Second {
		t.Fatalf("first ready key took %s", firstReady)
	}
	if reconcileReturned > 500*time.Millisecond {
		t.Fatalf("reconcile blocked for %s", reconcileReturned)
	}
}

func TestOrchestratorRunColdStartShutdownCleansLateStart(t *testing.T) {
	feed := &keyFeed{}
	feed.set([]RemoteKey{
		{ID: "hung", Transport: "mts", DocURL: "x"},
		{ID: "ok", Transport: "yandex", DocURL: "x"},
	})
	srv := stubControlServer(t, feed)
	o := NewOrchestrator(Config{
		ControlURL:      srv.URL,
		NodeToken:       "test-node",
		PollInterval:    50 * time.Millisecond,
		UsageInterval:   time.Hour,
		HeartbeatPeriod: time.Hour,
		ExitMode:        0,
	})
	release := make(chan struct{})
	var hungPort, okPort atomic.Int32
	late := make(chan *stubTransport, 1)
	o.startFn = func(k RemoteKey) (*worker, error) {
		idx, _, _, ok := o.ports.alloc()
		if !ok {
			return nil, errors.New("no port range capacity left on this node")
		}
		st := &stubTransport{}
		if k.ID == "hung" {
			hungPort.Store(int32(idx))
			<-release
			late <- st
		} else {
			okPort.Store(int32(idx))
		}
		return &worker{trans: st, portIdx: idx, transportName: k.Transport, docURL: k.DocURL}, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() {
		o.Run(ctx)
		close(runDone)
	}()
	waitFor(t, 3*time.Second, "healthy key started by Run loop", func() bool { return o.workerSnapshot()["ok"] != nil })
	waitFor(t, 3*time.Second, "hung key attempt in flight", func() bool {
		o.startMu.Lock()
		defer o.startMu.Unlock()
		_, ok := o.starting["hung"]
		return ok
	})
	cancel()
	select {
	case <-runDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after context cancellation")
	}
	if len(o.workerSnapshot()) != 0 {
		t.Fatalf("Run shutdown left %d workers registered", len(o.workerSnapshot()))
	}
	close(release)
	st := <-late
	waitFor(t, 2*time.Second, "late worker after shutdown stopped", func() bool { return st.stopped.Load() == 1 })
	first, _, _, ok := o.ports.alloc()
	if !ok {
		t.Fatal("port allocator unexpectedly empty")
	}
	second, _, _, ok := o.ports.alloc()
	if !ok {
		t.Fatal("port allocator returned only one range")
	}
	if int32(first) != hungPort.Load() || int32(second) != okPort.Load() {
		t.Fatalf("ports after shutdown = [%d %d], want [%d %d]", first, second, hungPort.Load(), okPort.Load())
	}
	o.ports.release(first)
	o.ports.release(second)
}
