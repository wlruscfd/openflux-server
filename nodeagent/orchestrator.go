// Package nodeagent lets an exit-node process serve many keys at once, picking up newly added/disabled keys from openflux-control instead of one fixed --url per process.
package nodeagent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/p1neappleXpress/OpenFlux/nodetunnel"
	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/avito"
	"github.com/p1neappleXpress/OpenFlux/transport/cupsonline"
	"github.com/p1neappleXpress/OpenFlux/transport/mailru"
	"github.com/p1neappleXpress/OpenFlux/transport/mts"
	"github.com/p1neappleXpress/OpenFlux/transport/okrelay"
	"github.com/p1neappleXpress/OpenFlux/transport/registry"
	"github.com/p1neappleXpress/OpenFlux/transport/yandex"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

type Config struct {
	ControlURL      string
	NodeToken       string
	PollInterval    time.Duration
	UsageInterval   time.Duration
	HeartbeatPeriod time.Duration
	ExitMode        nodetunnel.ExitMode
	// PortRangeSize: raw mode's outbound ports per key - trades keys-per-node against connections-per-key; 0 = DefaultPortRangeSize.
	PortRangeSize    int
	CaptchaSolveMode yandex.CaptchaSolveMode
	AvitoCookies     string
}

const DefaultPortRangeSize = 96

func DefaultConfig(controlURL, nodeToken string) Config {
	return Config{
		ControlURL:       controlURL,
		NodeToken:        nodeToken,
		PollInterval:     20 * time.Second,
		UsageInterval:    20 * time.Second,
		HeartbeatPeriod:  60 * time.Second,
		ExitMode:         nodetunnel.ExitModeRaw,
		PortRangeSize:    DefaultPortRangeSize,
		CaptchaSolveMode: yandex.CaptchaSolveModeOff,
	}
}

// worker is normally a client-facing (Yandex) transport paired with its own raw/proxy exit nodetunnel.
// For a cascaded key, tun is nil and relayTo holds the UDP link to the final-exit node instead - trans
// still means the Yandex side, so usage accounting (based on trans.Stats()) is unaffected either way.
type worker struct {
	trans   transport.Transport
	tun     *nodetunnel.TCPTunnel
	relayTo transport.Transport
	docURL  string
	portIdx int

	transportName string
	docURLs       []string
	e2e           bool
	token         string
	cookieHash    string

	lastSent uint64
	lastRecv uint64
}

// driftedFrom reports whether the panel changed something about this key that the running
// transport was built from. Without this an edited doc_url or transport would keep using the old
// one until the node itself restarted, which looks like the edit was silently ignored.
func (w *worker) driftedFrom(k RemoteKey) bool {
	if w.transportName != k.Transport || w.docURL != k.DocURL || w.e2e != k.E2EEncryption {
		return true
	}
	if w.e2e && w.token != k.Token {
		return true
	}
	if len(w.docURLs) != len(k.DocURLs) {
		return true
	}
	for i := range k.DocURLs {
		if w.docURLs[i] != k.DocURLs[i] {
			return true
		}
	}
	return false
}

// relayExitWorker is the other half of a cascade: it never talks to Yandex at all, just accepts the entry node's relayed traffic and runs a normal raw/proxy exit for it.
type relayExitWorker struct {
	trans   transport.Transport
	tun     *nodetunnel.TCPTunnel
	portIdx int
}

type Orchestrator struct {
	client *ControlClient
	cfg    Config

	mu               sync.Mutex
	workers          map[string]*worker
	relayExitWorkers map[string]*relayExitWorker
	ports            portAllocator
	lastSummaryAt    time.Time
	warnedAt         map[string]time.Time

	startMu       sync.Mutex
	startRetryAt  map[string]time.Time
	starting      map[string]*startAttempt
	desired       map[string]RemoteKey
	startSlots    chan struct{}
	providerSlots map[string]chan struct{}
	providerPace  map[string]time.Time
	startFn       func(RemoteKey) (*worker, error)
	startTimeout  time.Duration

	keySession     map[string]string
	keySessionHash map[string]string

	lastPollOK atomic.Int64
}

// Healthy says whether this process has reached the control plane and fetched its keys at least once.
func (o *Orchestrator) Healthy() bool { return o.lastPollOK.Load() != 0 }

func NewOrchestrator(cfg Config) *Orchestrator {
	rangeSize := cfg.PortRangeSize
	if rangeSize <= 0 {
		rangeSize = DefaultPortRangeSize
	}
	return &Orchestrator{
		client:           NewControlClient(cfg.ControlURL, cfg.NodeToken),
		cfg:              cfg,
		workers:          make(map[string]*worker),
		relayExitWorkers: make(map[string]*relayExitWorker),
		ports:            portAllocator{rangeSize: rangeSize},
	}
}

const (
	portRangeBase = 1025
	portRangeMax  = 65535
)

type portAllocator struct {
	mu        sync.Mutex
	rangeSize int
	next      int
	free      []int
}

func (p *portAllocator) alloc() (idx int, start, end uint16, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	fromFree := false
	if n := len(p.free); n > 0 {
		idx = p.free[n-1]
		p.free = p.free[:n-1]
		fromFree = true
	} else {
		idx = p.next
		p.next++
	}

	rangeStart := portRangeBase + idx*p.rangeSize
	rangeEnd := rangeStart + p.rangeSize - 1
	if rangeEnd > portRangeMax {
		if fromFree {
			p.free = append(p.free, idx)
		} else {
			p.next--
		}
		return 0, 0, 0, false
	}
	return idx, uint16(rangeStart), uint16(rangeEnd), true
}

func (p *portAllocator) release(idx int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.free = append(p.free, idx)
}

func (o *Orchestrator) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Add(3)

	go func() { defer wg.Done(); o.pollLoop(ctx) }()
	go func() { defer wg.Done(); o.usageLoop(ctx) }()
	go func() { defer wg.Done(); o.heartbeatLoop(ctx) }()

	wg.Wait()

	o.mu.Lock()
	defer o.mu.Unlock()
	for id, w := range o.workers {
		o.stopWorker(w)
		delete(o.workers, id)
	}
	for id, w := range o.relayExitWorkers {
		o.stopRelayExitWorker(w)
		delete(o.relayExitWorkers, id)
	}
}

func (o *Orchestrator) pollLoop(ctx context.Context) {
	o.reconcile(ctx)

	ticker := time.NewTicker(o.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.reconcile(ctx)
		}
	}
}

const (
	workerStartStagger          = 150 * time.Millisecond
	maxWorkerStartsPerReconcile = 512
	startRetryBackoff           = 5 * time.Minute
	workerStartConcurrency      = 16
	workerStartPerProvider      = 3
	workerStartTimeout          = 45 * time.Second
)

type startAttempt struct {
	key    RemoteKey
	ctx    context.Context
	cancel context.CancelFunc
}

type startResult struct {
	w   *worker
	err error
}

type cookieProvider interface {
	ProvideCookies(cookieStr string)
}

type docURLProvider interface {
	ProvideDocURL(raw string)
}

// applyCookies pushes freshly uploaded jars into the transports already running here and drops
// the session so the next attempt presents them. A key the client can pass a provider check on
// but this node cannot is the whole point: the jar arrives from outside, not from a solver.
func (o *Orchestrator) applyCookies(ctx context.Context) {
	jars, err := o.client.ListKeyCookies(ctx)
	if err != nil {
		utils.Debugf("[NODEAGENT] list cookies failed: %v", err)
		return
	}
	byKey := make(map[string]RemoteKeyCookie, len(jars))
	for _, j := range jars {
		if j.KeyID != "" && j.Cookies != "" {
			byKey[j.KeyID] = j
		}
	}
	o.mu.Lock()
	if o.keySession == nil {
		o.keySession = map[string]string{}
	}
	if o.keySessionHash == nil {
		o.keySessionHash = map[string]string{}
	}
	for id, j := range byKey {
		o.keySession[id] = j.Cookies
		h := cookieFingerprint(j.Cookies)
		if j.ResolvedURL != "" {
			h = cookieFingerprint(j.Cookies + "|" + j.ResolvedURL)
		}
		if h != "" {
			o.keySessionHash[id] = h
		}
	}
	o.mu.Unlock()
	o.applyCookiesWith(byKey)
}

func (o *Orchestrator) applyCookiesWith(byKey map[string]RemoteKeyCookie) {
	if len(byKey) == 0 {
		return
	}

	o.mu.Lock()
	targets := make([]struct {
		id   string
		w    *worker
		hash string
		jar  string
		url  string
	}, 0, len(byKey))
	for id, j := range byKey {
		w, ok := o.workers[id]
		if !ok {
			continue
		}
		hash := cookieFingerprint(j.Cookies)
		if j.ResolvedURL != "" {
			hash = cookieFingerprint(j.Cookies + "|" + j.ResolvedURL)
		}
		if hash == "" || hash == w.cookieHash {
			continue
		}
		w.cookieHash = hash
		targets = append(targets, struct {
			id   string
			w    *worker
			hash string
			jar  string
			url  string
		}{id: id, w: w, hash: hash, jar: j.Cookies, url: j.ResolvedURL})
	}
	o.mu.Unlock()

	for _, t := range targets {
		o.mu.Lock()
		current, stillActive := o.workers[t.id]
		o.mu.Unlock()
		if !stillActive || current != t.w {
			utils.Debugf("[NODEAGENT] worker for key %s no longer active, dropping uploaded cookies", t.id)
			continue
		}
		if _, isScript := managedScriptPkgs[t.w.transportName]; isScript {
			log.Printf("[NODEAGENT] key %s (%s): restarting with the uploaded session material (%d bytes)", t.id, t.w.transportName, len(t.jar))
			o.mu.Lock()
			delete(o.workers, t.id)
			o.mu.Unlock()
			o.stopWorker(t.w)
			continue
		}
		provider, ok := t.w.trans.(cookieProvider)
		if !ok {
			log.Printf("[NODEAGENT] key %s (%s): a cookie jar was uploaded but this transport cannot use it", t.id, t.w.transportName)
			continue
		}
		log.Printf("[NODEAGENT] key %s (%s): applying the uploaded cookie jar (%d bytes) and reconnecting", t.id, t.w.transportName, len(t.jar))
		provider.ProvideCookies(t.jar)
		if t.url != "" {
			if dprov, ok := t.w.trans.(docURLProvider); ok {
				dprov.ProvideDocURL(t.url)
			} else {
				log.Printf("[NODEAGENT] key %s (%s): resolved document url ignored, this transport does not take one", t.id, t.w.transportName)
			}
		}
		transport.ForceReconnect(t.w.trans)
	}
}

func cookieFingerprint(jar string) string {
	sum := sha256.Sum256([]byte(jar))
	return hex.EncodeToString(sum[:8])
}

// startBackoffActive reports whether a key that failed to start recently still has to wait.
// A provider that is throttling this node answers every attempt with an error, and trying
// again straight away only keeps the block alive, so a failed key waits a few minutes.
func (o *Orchestrator) startBackoffActive(keyID string) bool {
	o.startMu.Lock()
	defer o.startMu.Unlock()
	until, ok := o.startRetryAt[keyID]
	return ok && time.Now().Before(until)
}

func (o *Orchestrator) noteStartFailure(keyID string) {
	o.startMu.Lock()
	defer o.startMu.Unlock()
	if o.startRetryAt == nil {
		o.startRetryAt = make(map[string]time.Time)
	}
	o.startRetryAt[keyID] = time.Now().Add(startRetryBackoff)
}

func (o *Orchestrator) clearStartFailure(keyID string) {
	o.startMu.Lock()
	defer o.startMu.Unlock()
	delete(o.startRetryAt, keyID)
}

func (o *Orchestrator) avitoCookiesFor(keyID string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	jars, err := o.client.ListKeyCookies(ctx)
	if err != nil {
		utils.Debugf("[NODEAGENT] key %s: cookies lookup failed: %v", keyID, err)
	}
	for _, j := range jars {
		if j.KeyID == keyID && j.Cookies != "" {
			return j.Cookies
		}
	}
	return o.cfg.AvitoCookies
}

// reportRoomFailure tells the panel that the rooms of a key could not be made.
//
// A key whose transport makes its own rooms has no document until the exit creates them.
// When that fails the client has nothing to open, and the panel cannot tell that from a key
// that is simply waiting, so the reason is reported.
func (o *Orchestrator) reportRoomFailure(k RemoteKey, cause error) {
	if k.Transport != "cupsonline" && k.Transport != "avito" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := o.client.ReportRoomList(ctx, k.ID, "", cause.Error()); err != nil {
		utils.Debugf("[NODEAGENT] key %s (%s): room failure report failed: %v", k.ID, k.Transport, err)
	}
}

func (o *Orchestrator) publishRoomLists(trans transport.Transport, k RemoteKey) {
	rl, ok := trans.(interface {
		OnRoomList(func(string))
		RoomList() string
	})
	if !ok {
		return
	}
	var last atomic.Pointer[string]
	rl.OnRoomList(func(list string) {
		if list == "" || last.Load() == &list {
			return
		}
		published := list
		last.Store(&published)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			if _, err := o.client.ReportRoomList(ctx, k.ID, published, ""); err != nil {
				utils.Debugf("[NODEAGENT] key %s (%s): room list report failed: %v", k.ID, k.Transport, err)
			}
		}()
	})
}

func (o *Orchestrator) reconcile(ctx context.Context) {
	o.reconcileRelayExits(ctx)
	o.applyCookies(ctx)

	keys, err := o.client.ListKeys(ctx)
	if err != nil {
		o.warnThrottled("list-keys", "[NODEAGENT] cannot fetch keys from the controlplane (%s): %v", o.cfg.ControlURL, err)
		return
	}
	o.lastPollOK.Store(time.Now().UnixNano())

	active := make(map[string]RemoteKey, len(keys))
	avitoKeys := 0
	for _, k := range keys {
		active[k.ID] = k
		if k.Transport == "avito" {
			avitoKeys++
		}
	}
	avito.SetFleetSize(avitoKeys)

	var toStart []RemoteKey
	var toStop []*worker
	o.mu.Lock()
	o.desired = active
	for id, w := range o.workers {
		k, stillActive := active[id]
		if !stillActive {
			utils.Debugf("[NODEAGENT] stopping worker for key %s (no longer active)", id)
			toStop = append(toStop, w)
			delete(o.workers, id)
			continue
		}
		if w.driftedFrom(k) {
			utils.Debugf("[NODEAGENT] restarting worker for key %s (doc/transport/e2e changed in the panel)", id)
			toStop = append(toStop, w)
			delete(o.workers, id)
		}
	}

	for id, k := range active {
		if _, exists := o.workers[id]; exists {
			continue
		}
		if k.Transport == "ok" {
			continue
		}
		if o.startBackoffActive(id) {
			continue
		}
		if !managedTransportSupported(k.Transport) {
			utils.Debugf("[NODEAGENT] skipping key %s: managed mode does not support this transport today", id)
			continue
		}
		if k.Transport == "yandex_multistream" && len(k.DocURLs) < 2 {
			utils.Debugf("[NODEAGENT] skipping key %s: yandex_multistream needs 2+ doc_urls, got %d", id, len(k.DocURLs))
			continue
		}
		toStart = append(toStart, k)
	}
	o.mu.Unlock()

	for _, w := range toStop {
		o.stopWorker(w)
	}
	sort.Slice(toStart, func(i, j int) bool { return toStart[i].ID < toStart[j].ID })

	o.cancelStaleStarts(active)

	launched := 0
	for _, k := range toStart {
		if launched >= maxWorkerStartsPerReconcile {
			break
		}
		a := o.reserveStart(ctx, k)
		if a == nil {
			continue
		}
		launched++
		go o.runStart(a)
	}
	o.logSummary()
}

func keyConfigChanged(a, b RemoteKey) bool {
	if a.Transport != b.Transport || a.DocURL != b.DocURL || a.E2EEncryption != b.E2EEncryption {
		return true
	}
	if a.E2EEncryption && a.Token != b.Token {
		return true
	}
	if len(a.DocURLs) != len(b.DocURLs) {
		return true
	}
	for i := range a.DocURLs {
		if a.DocURLs[i] != b.DocURLs[i] {
			return true
		}
	}
	return false
}

func (o *Orchestrator) cancelStaleStarts(active map[string]RemoteKey) {
	o.startMu.Lock()
	for id, a := range o.starting {
		k, ok := active[id]
		if ok && !keyConfigChanged(a.key, k) {
			continue
		}
		delete(o.starting, id)
		a.cancel()
	}
	o.startMu.Unlock()
}

func (o *Orchestrator) reserveStart(parent context.Context, k RemoteKey) *startAttempt {
	o.startMu.Lock()
	defer o.startMu.Unlock()
	if o.startRetryAt == nil {
		o.startRetryAt = map[string]time.Time{}
	}
	if o.starting == nil {
		o.starting = map[string]*startAttempt{}
	}
	if _, exists := o.starting[k.ID]; exists {
		return nil
	}
	if until, ok := o.startRetryAt[k.ID]; ok && time.Now().Before(until) {
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	a := &startAttempt{key: k, ctx: ctx, cancel: cancel}
	o.starting[k.ID] = a
	return a
}

func (o *Orchestrator) startTimeoutOr() time.Duration {
	if o.startTimeout > 0 {
		return o.startTimeout
	}
	return workerStartTimeout
}

func (o *Orchestrator) acquireStartSlot(a *startAttempt) bool {
	o.startMu.Lock()
	if o.startSlots == nil {
		o.startSlots = make(chan struct{}, workerStartConcurrency)
	}
	if o.providerSlots == nil {
		o.providerSlots = map[string]chan struct{}{}
	}
	if o.providerPace == nil {
		o.providerPace = map[string]time.Time{}
	}
	prov := o.providerSlots[a.key.Transport]
	if prov == nil {
		prov = make(chan struct{}, workerStartPerProvider)
		o.providerSlots[a.key.Transport] = prov
	}
	global := o.startSlots
	o.startMu.Unlock()

	select {
	case prov <- struct{}{}:
	case <-a.ctx.Done():
		return false
	}
	select {
	case global <- struct{}{}:
	case <-a.ctx.Done():
		<-prov
		return false
	}
	if !o.paceProvider(a.key.Transport, a.ctx) {
		<-global
		<-prov
		return false
	}
	return true
}

func (o *Orchestrator) paceProvider(provider string, ctx context.Context) bool {
	for {
		o.startMu.Lock()
		now := time.Now()
		next := o.providerPace[provider]
		if !next.After(now) {
			o.providerPace[provider] = now.Add(workerStartStagger)
			o.startMu.Unlock()
			return true
		}
		o.startMu.Unlock()
		timer := time.NewTimer(next.Sub(now))
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
}

func (o *Orchestrator) releaseStartSlot(provider string) {
	o.startMu.Lock()
	global := o.startSlots
	prov := o.providerSlots[provider]
	o.startMu.Unlock()
	if global != nil {
		<-global
	}
	if prov != nil {
		<-prov
	}
}

func (o *Orchestrator) runStart(a *startAttempt) {
	if !o.acquireStartSlot(a) {
		o.abandonStart(a, false)
		return
	}
	defer o.releaseStartSlot(a.key.Transport)
	if a.ctx.Err() != nil {
		o.abandonStart(a, false)
		return
	}
	startFn := o.startFn
	if startFn == nil {
		startFn = o.startWorker
	}
	done := make(chan startResult, 1)
	go func() {
		w, err := startFn(a.key)
		done <- startResult{w: w, err: err}
	}()
	timer := time.NewTimer(o.startTimeoutOr())
	defer timer.Stop()
	select {
	case r := <-done:
		o.finishStart(a, r.w, r.err)
	case <-a.ctx.Done():
		o.abandonStart(a, false)
		go o.discardLateStart(done)
	case <-timer.C:
		o.abandonStart(a, true)
		go o.discardLateStart(done)
	}
}

func (o *Orchestrator) discardLateStart(done <-chan startResult) {
	r := <-done
	if r.w != nil && r.err == nil {
		o.stopWorker(r.w)
	}
}

func (o *Orchestrator) abandonStart(a *startAttempt, timedOut bool) {
	o.startMu.Lock()
	own := o.starting[a.key.ID] == a
	if own {
		delete(o.starting, a.key.ID)
		if timedOut {
			if o.startRetryAt == nil {
				o.startRetryAt = map[string]time.Time{}
			}
			o.startRetryAt[a.key.ID] = time.Now().Add(startRetryBackoff)
		}
	}
	o.startMu.Unlock()
	if own && timedOut {
		o.reportStartFailure(a.key, fmt.Errorf("start did not finish within %s", o.startTimeoutOr()))
	}
}

func (o *Orchestrator) finishStart(a *startAttempt, w *worker, err error) {
	if err == nil && w == nil {
		err = fmt.Errorf("key %s: start returned no worker", a.key.ID)
	}
	if err != nil {
		o.startMu.Lock()
		own := o.starting[a.key.ID] == a
		if own {
			delete(o.starting, a.key.ID)
			if o.startRetryAt == nil {
				o.startRetryAt = map[string]time.Time{}
			}
			o.startRetryAt[a.key.ID] = time.Now().Add(startRetryBackoff)
		}
		o.startMu.Unlock()
		if own {
			o.reportStartFailure(a.key, err)
		}
		return
	}

	o.startMu.Lock()
	if o.starting[a.key.ID] != a {
		o.startMu.Unlock()
		o.stopWorker(w)
		return
	}
	o.mu.Lock()
	k, active := o.desired[a.key.ID]
	if !active || keyConfigChanged(a.key, k) {
		o.mu.Unlock()
		delete(o.starting, a.key.ID)
		o.startMu.Unlock()
		o.stopWorker(w)
		return
	}
	if _, exists := o.workers[a.key.ID]; exists {
		o.mu.Unlock()
		delete(o.starting, a.key.ID)
		o.startMu.Unlock()
		o.stopWorker(w)
		return
	}
	if o.keySessionHash != nil {
		w.cookieHash = o.keySessionHash[a.key.ID]
	}
	o.workers[a.key.ID] = w
	delete(o.starting, a.key.ID)
	delete(o.startRetryAt, a.key.ID)
	o.mu.Unlock()
	o.startMu.Unlock()
	log.Printf("[NODEAGENT] key %s (%s): worker started", a.key.ID, a.key.Transport)
}

func (o *Orchestrator) reportStartFailure(k RemoteKey, err error) {
	o.reportRoomFailure(k, err)
	if o.cfg.ExitMode == nodetunnel.ExitModeRaw && strings.Contains(err.Error(), "no port range capacity") {
		log.Printf("[NODEAGENT] key %s not started: %v - this node has reached its concurrent-key ceiling (raise it with --port-range-size, or run another node)", k.ID, err)
		return
	}
	o.warnThrottled("start-"+k.ID, "[NODEAGENT] key %s (%s) not started: %v", k.ID, k.Transport, err)
	utils.Debugf("[NODEAGENT] failed to start worker for key %s: %v", k.ID, err)
}

// reconcileRelayExits is the final-exit half of a cascade, polled on the same tick as the regular
// entry-role reconcile above - a physical node can serve either role, or both, for different keys.
func (o *Orchestrator) reconcileRelayExits(ctx context.Context) {
	keys, err := o.client.ListRelayExitKeys(ctx)
	if err != nil {
		utils.Debugf("[NODEAGENT] list relay exit keys failed: %v", err)
		return
	}

	active := make(map[string]RelayExitKey, len(keys))
	for _, k := range keys {
		active[k.ID] = k
	}

	o.mu.Lock()
	for id, w := range o.relayExitWorkers {
		if _, stillActive := active[id]; !stillActive {
			utils.Debugf("[NODEAGENT] stopping relay-exit worker for key %s (no longer active)", id)
			o.stopRelayExitWorker(w)
			delete(o.relayExitWorkers, id)
		}
	}
	var toStart []RelayExitKey
	for id, k := range active {
		if _, exists := o.relayExitWorkers[id]; !exists {
			toStart = append(toStart, k)
		}
	}
	o.mu.Unlock()

	for _, k := range toStart {
		w, err := o.startRelayExitWorker(k)
		if err != nil {
			utils.Debugf("[NODEAGENT] failed to start relay-exit worker for key %s: %v", k.ID, err)
			continue
		}
		utils.Debugf("[NODEAGENT] started relay-exit worker for key %s", k.ID)
		o.mu.Lock()
		o.relayExitWorkers[k.ID] = w
		o.mu.Unlock()
	}
}

func (o *Orchestrator) startRelayExitWorker(k RelayExitKey) (*relayExitWorker, error) {
	portIdx := -1
	var portStart, portEnd uint16
	if o.cfg.ExitMode == nodetunnel.ExitModeRaw {
		var ok bool
		portIdx, portStart, portEnd, ok = o.ports.alloc()
		if !ok {
			return nil, fmt.Errorf("no port range capacity left on this node")
		}
	}

	relay := transport.Transport(nil)
	if k.Transport == "ok" {
		relay = okrelay.NewListener(net.JoinHostPort("0.0.0.0", strconv.Itoa(k.RelayPort)), k.Token, transport.DefaultConfig())
	} else {
		relay = transport.NewUDPRelayTransport(net.JoinHostPort("0.0.0.0", strconv.Itoa(k.RelayPort)), "", k.Token, false, transport.DefaultConfig())
	}
	if err := relay.Start(); err != nil {
		if portIdx >= 0 {
			o.ports.release(portIdx)
		}
		return nil, fmt.Errorf("start relay listener: %w", err)
	}

	tun := nodetunnel.NewTCPTunnelMode(relay, true, o.cfg.ExitMode)
	if portIdx >= 0 {
		tun.SetPortRange(portStart, portEnd)
	}
	return &relayExitWorker{trans: relay, tun: tun, portIdx: portIdx}, nil
}

func (o *Orchestrator) stopRelayExitWorker(w *relayExitWorker) {
	w.trans.Stop()
	w.tun.Close()
	if w.portIdx >= 0 {
		o.ports.release(w.portIdx)
	}
}

// startRelayBridgeWorker is the entry half of a cascade: it never touches raw sockets or gvisor at
// all, just pipes decoded bytes between the client-facing Yandex transport and the UDP link to the
// final-exit node, which is the one that actually dials the real internet.
func (o *Orchestrator) startRelayBridgeWorker(k RemoteKey) (*worker, error) {
	if k.Transport != "yandex" {
		return nil, fmt.Errorf("key %s: cascade only supports the yandex transport today", k.ID)
	}
	// E2E is meant to hide payload from anyone but the client and the final exit - an entry node that unwrapped it here would defeat that, so cascade+E2E is refused rather than silently getting the boundary wrong.
	if k.E2EEncryption {
		return nil, fmt.Errorf("key %s: e2e_encryption + cascade isn't supported yet (the final-exit node would need to own the E2E unwrap, not this one)", k.ID)
	}

	yd := yandex.NewYandexDocsTransport(k.DocURL, transport.DefaultConfig())
	yd.EnableSelfCompression()
	yd.SetCaptchaSolveMode(o.cfg.CaptchaSolveMode)
	if err := yd.Start(); err != nil {
		return nil, err
	}

	relay := transport.NewUDPRelayTransport(":0", net.JoinHostPort(*k.RelayHost, strconv.Itoa(*k.RelayPort)), k.Token, true, transport.DefaultConfig())
	if err := relay.Start(); err != nil {
		yd.Stop()
		return nil, fmt.Errorf("start relay link: %w", err)
	}

	yd.Receive(func(data []byte) {
		if err := relay.Send(data); err != nil {
			utils.Debugf("[NODEAGENT] relay send failed for key %s: %v", k.ID, err)
		}
	})
	relay.Receive(func(data []byte) {
		if err := yd.Send(data); err != nil {
			utils.Debugf("[NODEAGENT] yandex send failed for key %s: %v", k.ID, err)
		}
	})

	return &worker{
		trans:         yd,
		relayTo:       relay,
		docURL:        k.DocURL,
		token:         k.Token,
		portIdx:       -1,
		transportName: k.Transport,
		docURLs:       append([]string(nil), k.DocURLs...),
		e2e:           k.E2EEncryption,
	}, nil
}

// startScriptWorker builds the carrier for a key whose transport has no
// built-in implementation: a signed script package, embedded or fetched from
// the transports catalog. A failed attempt releases the port reservation.
func (o *Orchestrator) startScriptWorker(k RemoteKey, portIdx *int) (transport.Transport, error) {
	if k.E2EEncryption {
		if *portIdx >= 0 {
			o.ports.release(*portIdx)
			*portIdx = -1
		}
		return nil, fmt.Errorf("key %s: the %s transport doesn't support e2e_encryption yet", k.ID, k.Transport)
	}
	o.mu.Lock()
	session := o.keySession[k.ID]
	o.mu.Unlock()
	tr, err := newScriptTransport(k.Transport, k.DocURL, session)
	if err != nil {
		if *portIdx >= 0 {
			o.ports.release(*portIdx)
			*portIdx = -1
		}
		return nil, err
	}
	return tr, nil
}

func (o *Orchestrator) startWorker(k RemoteKey) (*worker, error) {
	if k.IsRelayed() {
		return o.startRelayBridgeWorker(k)
	}

	// Raw mode needs a disjoint port range per worker (see TCPTunnel.SetPortRange); proxy mode's plain net.Dial needs no such reservation.
	portIdx := -1
	var portStart, portEnd uint16
	if o.cfg.ExitMode == nodetunnel.ExitModeRaw {
		var ok bool
		portIdx, portStart, portEnd, ok = o.ports.alloc()
		if !ok {
			return nil, fmt.Errorf("no port range capacity left on this node")
		}
	}

	// e2e_encryption is binding: if it's on for a key but there's no token to derive a matching key, refuse to start the worker rather than silently running unencrypted.
	if k.E2EEncryption && k.Token == "" {
		if portIdx >= 0 {
			o.ports.release(portIdx)
		}
		return nil, fmt.Errorf("key %s has e2e_encryption on but no usable token", k.ID)
	}

	// For yandex_multistream, each stream must compress/encrypt itself before MultiStreamTransport sees the data, since Send() reads streamIndex off what it assumes is a raw header.
	wrapStream := func(yd *yandex.YandexDocsTransport, idx int, perStreamKey bool) transport.Transport {
		yd.SetCaptchaSolveMode(o.cfg.CaptchaSolveMode)
		if !k.E2EEncryption {
			yd.EnableSelfCompression()
			return yd
		}
		if perStreamKey {
			yd.EnableEncryptedSelfCompressionForStream(k.Token, true, idx)
		} else {
			yd.EnableEncryptedSelfCompression(k.Token, true)
		}
		return yd
	}

	var trans transport.Transport
	label := k.DocURL
	switch k.Transport {
	case "boards":
		if k.E2EEncryption {
			if portIdx >= 0 {
				o.ports.release(portIdx)
			}
			return nil, fmt.Errorf("key %s: boards transport doesn't support e2e_encryption yet", k.ID)
		}
		trans = yandex.NewBoardsBatched(yandex.NewBoardsTransport(k.DocURL, transport.DefaultConfig()))
	case "mailru":
		if k.E2EEncryption {
			if portIdx >= 0 {
				o.ports.release(portIdx)
			}
			return nil, fmt.Errorf("key %s: mailru transport doesn't support e2e_encryption yet", k.ID)
		}
		trans = transport.NewCompressedTransport(mailru.NewMailruDocsTransport(k.DocURL, transport.DefaultConfig()))
	case "mts":
		if k.E2EEncryption {
			if portIdx >= 0 {
				o.ports.release(portIdx)
			}
			return nil, fmt.Errorf("key %s: mts transport doesn't support e2e_encryption yet", k.ID)
		}
		trans = newMTSExitTransport(k.DocURL)
	case "telemost":
		if k.E2EEncryption {
			if portIdx >= 0 {
				o.ports.release(portIdx)
			}
			return nil, fmt.Errorf("key %s: telemost transport doesn't support e2e_encryption yet", k.ID)
		}
		trans = yandex.NewTelemostBatched(k.DocURL, true, transport.DefaultConfig())
	case "ktalk", "dion":
		if k.E2EEncryption {
			if portIdx >= 0 {
				o.ports.release(portIdx)
			}
			return nil, fmt.Errorf("key %s: %s transport doesn't support e2e_encryption yet", k.ID, k.Transport)
		}
		conference, buildErr := newConferenceExitTransport(k.Transport, k.DocURL)
		if buildErr != nil {
			if portIdx >= 0 {
				o.ports.release(portIdx)
			}
			return nil, fmt.Errorf("key %s: %w", k.ID, buildErr)
		}
		trans = conference
	case "cupsonline":
		if k.E2EEncryption {
			if portIdx >= 0 {
				o.ports.release(portIdx)
			}
			return nil, fmt.Errorf("key %s: cupsonline transport doesn't support e2e_encryption yet", k.ID)
		}
		trans = transport.NewBatchedTransport(cupsonline.NewCupsonlineTransport(k.DocURL, transport.DefaultConfig(), false))
		o.publishRoomLists(trans, k)
	case "bitrix", "pruffme", "bitrix-call":
		var scriptErr error
		trans, scriptErr = o.startScriptWorker(k, &portIdx)
		if scriptErr != nil {
			if portIdx >= 0 {
				o.ports.release(portIdx)
			}
			return nil, scriptErr
		}
	case "avito":
		if k.E2EEncryption {
			if portIdx >= 0 {
				o.ports.release(portIdx)
			}
			return nil, fmt.Errorf("key %s: avito transport doesn't support e2e_encryption yet", k.ID)
		}
		trans = transport.NewStripedRoom(avito.NewAvitoTransport(k.DocURL, transport.DefaultConfig(), o.avitoCookiesFor(k.ID), false))
		o.publishRoomLists(trans, k)
	case "yandex_multistream":
		streams := make([]transport.Transport, len(k.DocURLs))
		for i, url := range k.DocURLs {
			streams[i] = wrapStream(yandex.NewYandexDocsTransport(url, transport.DefaultConfig()), i, true)
		}
		trans = transport.NewMultiStreamTransport(streams)
		label = strings.Join(k.DocURLs, ",")
	default:
		switch k.Transport {
		case "", "yandex":
			trans = wrapStream(yandex.NewYandexDocsTransport(k.DocURL, transport.DefaultConfig()), 0, false)
		default:
			var scriptErr error
			trans, scriptErr = o.startScriptWorker(k, &portIdx)
			if scriptErr != nil {
				if portIdx >= 0 {
					o.ports.release(portIdx)
				}
				return nil, scriptErr
			}
		}
	}
	transport.SetEventCallback(trans, keyEventLogger(k.ID, k.Transport))
	if err := trans.Start(); err != nil {
		if portIdx >= 0 {
			o.ports.release(portIdx)
		}
		return nil, err
	}
	tun := nodetunnel.NewTCPTunnelMode(trans, true, o.cfg.ExitMode)
	tun.TuneFor(k.Transport)
	if portIdx >= 0 {
		tun.SetPortRange(portStart, portEnd)
	}
	return &worker{
		trans:         trans,
		tun:           tun,
		docURL:        label,
		portIdx:       portIdx,
		transportName: k.Transport,
		docURLs:       append([]string(nil), k.DocURLs...),
		e2e:           k.E2EEncryption,
		token:         k.Token,
	}, nil
}

// newMTSExitTransport must mirror how the client builds its mts transport in mobile.wrapGeneric.
// The client wraps mts in a CompressedTransport, which prefixes each packet with a marker byte;
// an exit that skips the wrapper receives every packet with that marker still attached, so the
// IPv4 header lands at offset 1 and the tunnel discards it without an error. mts was silently
// one-way until this was matched.
func newMTSExitTransport(docURL string) transport.Transport {
	return transport.NewCompressedTransport(mts.NewTransport(docURL, transport.DefaultConfig()))
}

func newManagedKtalkExitTransport(inner transport.Transport) transport.Transport {
	return transport.NewCodecTransport(inner, transport.CodecBatched, false)
}

func newConferenceExitTransport(typ, docURL string) (transport.Transport, error) {
	opts := registry.Options{Base: transport.DefaultConfig(), IsExit: true}
	if typ != "ktalk" {
		return registry.NewBatchedConference(typ, docURL, opts)
	}
	if strings.TrimSpace(docURL) == "" {
		return nil, fmt.Errorf("ktalk: doc_url is required")
	}
	inner, err := registry.New(typ, strings.TrimSpace(docURL), nil, opts)
	if err != nil {
		return nil, err
	}
	return newManagedKtalkExitTransport(inner), nil
}

func (o *Orchestrator) stopWorker(w *worker) {
	w.trans.Stop()
	if w.tun != nil {
		w.tun.Close()
	}
	if w.relayTo != nil {
		w.relayTo.Stop()
	}
	if w.portIdx >= 0 {
		o.ports.release(w.portIdx)
	}
}

func (o *Orchestrator) usageLoop(ctx context.Context) {
	ticker := time.NewTicker(o.cfg.UsageInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.reportUsage(ctx)
		}
	}
}

func (o *Orchestrator) reportUsage(ctx context.Context) {
	o.mu.Lock()
	deltas := make([]UsageDelta, 0, len(o.workers))
	for id, w := range o.workers {
		stats := w.trans.Stats()
		sentDelta := diffCounter(w.lastSent, stats.BytesSent)
		recvDelta := diffCounter(w.lastRecv, stats.BytesReceived)
		w.lastSent = stats.BytesSent
		w.lastRecv = stats.BytesReceived

		if sentDelta == 0 && recvDelta == 0 {
			continue
		}
		deltas = append(deltas, UsageDelta{
			KeyID:              id,
			BytesSentDelta:     int64(sentDelta),
			BytesReceivedDelta: int64(recvDelta),
		})
	}
	o.mu.Unlock()

	if len(deltas) == 0 {
		return
	}

	// The control plane rejects a usage request over 1000 deltas outright rather than partially applying it, so this chunks reports to keep enforcement correct past that scale.
	const usageChunkSize = 1000
	var disabledNow []string
	for start := 0; start < len(deltas); start += usageChunkSize {
		end := start + usageChunkSize
		if end > len(deltas) {
			end = len(deltas)
		}
		chunkDisabled, err := o.client.ReportUsage(ctx, deltas[start:end])
		if err != nil {
			utils.Debugf("[NODEAGENT] report usage failed: %v", err)
			continue
		}
		disabledNow = append(disabledNow, chunkDisabled...)
	}

	if len(disabledNow) == 0 {
		return
	}

	var toStop []*worker
	o.mu.Lock()
	for _, id := range disabledNow {
		if w, ok := o.workers[id]; ok {
			utils.Debugf("[NODEAGENT] key %s went over quota, stopping worker", id)
			toStop = append(toStop, w)
			delete(o.workers, id)
		}
	}
	o.mu.Unlock()
	for _, w := range toStop {
		o.stopWorker(w)
	}
}

// diffCounter treats a negative-looking diff (from a transport reconnect resetting counters) as "count from zero again" rather than underflowing a uint64 subtraction.
func diffCounter(previous, current uint64) uint64 {
	if current < previous {
		return current
	}
	return current - previous
}

func (o *Orchestrator) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(o.cfg.HeartbeatPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := o.client.Heartbeat(ctx); err != nil {
				utils.Debugf("[NODEAGENT] heartbeat failed: %v", err)
			}
		}
	}
}
