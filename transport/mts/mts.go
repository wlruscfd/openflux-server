package mts

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mrand "math/rand"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

const (
	mtsOrigin    = "https://my.mts-link.ru"
	mtsReserveWS = "wss://wsboard2.mts-link.ru/boards"
	mtsUA        = "Mozilla/5.0 (Linux; Android 15; Pixel 9) AppleWebKit/537.36 " +
		"(KHTML, like Gecko) Chrome/153.0.0.0 Mobile Safari/537.36"

	// 20s matches the boards transport against a comparable websocket board. A 60s interval risks
	// the board's own idle timeout closing the session between pings, which shows up as a
	// multi-second stall while the reconnect loop climbs its backoff.
	mtsPingInterval  = 20 * time.Second
	mtsReadDeadline  = 90 * time.Second
	mtsWriteDeadline = 10 * time.Second
	mtsDialTimeout   = 15 * time.Second
	mtsHTTPTimeout   = 15 * time.Second
	mtsMaxAttempt    = 10

	mtsDefaultBatchBytes = 48 * 1024
	mtsDefaultBatchCount = 64

	mtsSendWait = 250 * time.Millisecond

	mtsStashBytes = 64 * 1024

	mtsCursorY = 123.0
)

// The linger is the only knob that decides how many packets ride in one board message.
// Measured at 20ms it moved neither the transport rate (2024 vs 2048 KB/s on the same live
// test) nor the end-to-end throughput, so per-message overhead is not the limiter here. Kept
// tunable, but left at the low-latency default.
var mtsLinger = envDurationMs("OPENFLUX_MTS_LINGER_MS", 2)

type mtsInfo struct {
	boardUID   string
	token      string
	clientUID  string
	prefix     string
	signature  string
	appDomain  string
	wsDomain   string
	reserveWs  string
	pod        string
	reservePod string
	temporary  bool
	accessTok  string
	guestName  string
	pageOrigin string
}

// pageOriginFor keeps the transport on the host the share link actually points at: boards are
// served from both my.mts-link.ru and doski.mts-link.ru, and a UID is only meaningful on its own
// host - asking the other one for it answers 400.
func pageOriginFor(docURL string) string {
	u, err := url.Parse(strings.TrimSpace(docURL))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return mtsOrigin
	}
	return u.Scheme + "://" + u.Host
}

type mtsSession struct {
	Info    mtsInfo
	Conn    *websocket.Conn
	writeMu sync.Mutex

	sessionUID atomic.Pointer[string]
}

type Transport struct {
	*transport.BaseTransport

	url string

	session atomic.Pointer[mtsSession]

	onDataMu sync.RWMutex
	onData   func([]byte)

	closeOnce sync.Once
	done      chan struct{}

	wakeMu   sync.Mutex
	wakeChan chan struct{}

	forceChan  chan struct{}
	stashReady chan struct{}

	out     chan []byte
	started atomic.Bool

	// Opt-in packet tracing, enabled while the mts wire format is being diagnosed.
	tracePackets atomic.Bool

	stats flushStats

	batchBytes int
	batchCount int

	stashMu  sync.Mutex
	stash    [][]byte
	stashLen int
}

func NewTransport(rawURL string, config transport.TransportConfig) *Transport {
	return &Transport{
		BaseTransport: transport.NewBaseTransport(config),
		url:           rawURL,
		done:          make(chan struct{}),
		out:           make(chan []byte, config.MaxQueueSize),
		batchBytes:    envInt("OPENFLUX_MTS_BATCH_BYTES", mtsDefaultBatchBytes),
		batchCount:    envInt("OPENFLUX_MTS_BATCH_COUNT", mtsDefaultBatchCount),
	}
}

func envInt(name string, def int) int {
	if v := os.Getenv(name); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func envDurationMs(name string, def int) time.Duration {
	if v := os.Getenv(name); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return time.Duration(n) * time.Millisecond
		}
	}
	return time.Duration(def) * time.Millisecond
}

func (t *Transport) Start() error {
	if err := t.BaseTransport.Start(); err != nil {
		return err
	}
	boardUID := extractBoardUID(t.url)
	if boardUID == "" {
		return fmt.Errorf("mts: no board UID in URL %q", t.url)
	}

	t.closeOnce = sync.Once{}
	t.done = make(chan struct{})
	t.forceChan = make(chan struct{}, 1)
	t.stashReady = make(chan struct{}, 1)
	utils.SafeGo("mts.writer", t.writerLoop)
	utils.SafeGo("mts.connect", func() { t.connectLoop(boardUID) })
	return nil
}

func (t *Transport) Stop() error {
	t.closeOnce.Do(func() { close(t.done) })
	if s := t.session.Load(); s != nil && s.Conn != nil {
		s.Conn.Close()
	}
	t.SetConnected(false)
	return t.BaseTransport.Stop()
}

func (t *Transport) ForceReconnect() {
	select {
	case t.forceChan <- struct{}{}:
	default:
	}
	if s := t.session.Load(); s != nil && s.Conn != nil {
		s.Conn.Close()
		return
	}
	t.wakeMu.Lock()
	wake := t.wakeChan
	t.wakeChan = nil
	t.wakeMu.Unlock()
	if wake != nil {
		close(wake)
	}
}

// SetPacketTrace enables verbose per-packet logging of what this side hands to the board.
func (t *Transport) SetPacketTrace(on bool) {
	t.tracePackets.Store(on)
}

func mtsHex(b []byte, n int) string {
	if len(b) < n {
		n = len(b)
	}
	if n == 0 {
		return "(empty)"
	}
	var sb strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&sb, "%02x ", b[i])
	}
	return strings.TrimSpace(sb.String())
}

func (t *Transport) Send(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	if t.tracePackets.Load() {
		utils.Debugf("[MTS-SEND] %d bytes | head=%s", len(cp), mtsHex(cp, 24))
	}
	timer := time.NewTimer(mtsSendWait)
	defer timer.Stop()
	select {
	case t.out <- cp:
		return nil
	case <-t.done:
		return fmt.Errorf("mts: closed")
	case <-timer.C:
		return fmt.Errorf("mts: queue full")
	}
}

func (t *Transport) Receive(cb func([]byte)) {
	t.onDataMu.Lock()
	t.onData = cb
	t.onDataMu.Unlock()
}

func (t *Transport) IsConnected() bool {
	return t.BaseTransport.IsConnected()
}

func (t *Transport) writerLoop() {
	t.started.Store(true)
	defer t.started.Store(false)

	batch := make([][]byte, 0, t.batchCount)
	size := 0

	reset := func() {
		batch = batch[:0]
		size = 0
	}
	add := func(p []byte) {
		batch = append(batch, p)
		size += len(p) + 2
	}

	for {
		select {
		case <-t.done:
			return
		default:
		}

		if sess := t.session.Load(); sess != nil && sess.sessionUID.Load() != nil {
			t.stashMu.Lock()
			for len(t.stash) > 0 && len(batch) < t.batchCount && size < t.batchBytes {
				p := t.stash[0]
				t.stash[0] = nil
				t.stash = t.stash[1:]
				t.stashLen -= len(p)
				add(p)
			}
			t.stashMu.Unlock()
			if len(batch) > 0 {
				if !t.sendBatch(sess, batch, size) {
					t.stashMu.Lock()
					t.stash = append(append([][]byte(nil), batch...), t.stash...)
					t.stashLen += size - 2*len(batch)
					t.stashMu.Unlock()
				}
				reset()
				continue
			}
		}

		select {
		case <-t.done:
			return
		case p := <-t.out:
			add(p)
		case <-t.stashReady:
			continue
		}

	drain:
		for len(batch) < t.batchCount && size < t.batchBytes {
			select {
			case p := <-t.out:
				add(p)
			default:
				break drain
			}
		}

		if len(batch) < t.batchCount && size < t.batchBytes {
			timer := time.NewTimer(mtsLinger)
			select {
			case p := <-t.out:
				add(p)
			case <-timer.C:
			case <-t.done:
				timer.Stop()
				return
			}
			timer.Stop()
		drainAgain:
			for len(batch) < t.batchCount && size < t.batchBytes {
				select {
				case p := <-t.out:
					add(p)
				default:
					break drainAgain
				}
			}
		}

		if len(batch) == 0 {
			reset()
			continue
		}
		t.flush(batch, size)
		reset()
	}
}

// flushStats accumulates what the board is actually being asked to carry, so a throughput
// problem can be told apart from a packing one: a low packets-per-message figure means the cost
// is per message, not per byte.
type flushStats struct {
	messages   atomic.Uint64
	packets    atomic.Uint64
	bytes      atomic.Uint64
	lastReport atomic.Int64
}

func (t *Transport) recordFlush(packets, size int) {
	s := &t.stats
	s.messages.Add(1)
	s.packets.Add(uint64(packets))
	s.bytes.Add(uint64(size))

	now := time.Now().Unix()
	prev := s.lastReport.Load()
	if now-prev < 10 || !s.lastReport.CompareAndSwap(prev, now) {
		return
	}
	m, p, b := s.messages.Swap(0), s.packets.Swap(0), s.bytes.Swap(0)
	if m == 0 {
		return
	}
	utils.Debugf("[MTS-STATS] %d msg/s, %.2f packets/msg, %.1f KB/s",
		m/10, float64(p)/float64(m), float64(b)/10/1024)
}

func (t *Transport) flush(batch [][]byte, size int) {
	s := t.session.Load()
	t.stashMu.Lock()
	backlog := len(t.stash) > 0
	t.stashMu.Unlock()
	if backlog || s == nil || s.Conn == nil || s.sessionUID.Load() == nil || !t.sendBatch(s, batch, size) {
		t.stashPackets(batch, size)
	}
}

func (t *Transport) sendBatch(s *mtsSession, batch [][]byte, size int) bool {
	frame := transport.EncodeBatch(batch)
	if t.tracePackets.Load() {
		utils.Debugf("[MTS-FRAME] %d bytes packets=%d | frame=%s pkt0=%s",
			len(frame), len(batch), mtsHex(frame, 24), mtsHex(batch[0], 24))
	}
	if err := t.sendCursor(s, frame); err != nil {
		utils.Debugf("[MTS] cursor send: %v", err)
		t.session.CompareAndSwap(s, nil)
		s.Conn.Close()
		return false
	}
	t.RecordSend(size)
	t.recordFlush(len(batch), size)
	return true
}

func (t *Transport) stashPackets(batch [][]byte, size int) {
	t.stashMu.Lock()
	defer t.stashMu.Unlock()
	for _, p := range batch {
		if t.stashLen+len(p) > mtsStashBytes {
			return
		}
		t.stash = append(t.stash, p)
		t.stashLen += len(p)
	}
}

func extractBoardUID(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	path := strings.Trim(u.Path, "/")
	parts := strings.Split(path, "/")
	for i := 0; i+1 < len(parts); i++ {
		if parts[i] == "board" && parts[i+1] != "" {
			return parts[i+1]
		}
	}
	if len(parts) > 0 {
		last := parts[len(parts)-1]
		if uuidRe.MatchString(last) {
			return last
		}
	}
	return u.Query().Get("boardUID")
}

var uuidRe = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)

func randomGuestName() string {
	var b [3]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("guest_%06x", time.Now().UnixNano()&0xffffff)
	}
	return "guest_" + hex.EncodeToString(b[:])
}

// A board that no longer takes guests answers 200 with a page that carries no guest identity and
// no error of its own. Saying "the identity is missing" there points at the parser and sends the
// reader off to re-reverse the carrier, which is exactly how this page was once mistaken for a
// broken frontend.
var accessDeniedRe = regexp.MustCompile(`Нет доступа к доске|access to the board`)

// errBoardGuestDenied is the final answer of a board that no longer takes guests: the owner closed
// it or the share link expired. No retry opens it, and with dozens of such boards behind the shared
// connect gate every retry starves the sessions that could still come up, which a user sees as a
// tunnel that carries traffic one way.
var errBoardGuestDenied = errors.New("the board refuses guest access; its owner has to open it for guests or the link has expired")

func jsStringField(html, name string) string {
	re := regexp.MustCompile(name + `\s*:\s*"([^"]*)"`)
	m := re.FindStringSubmatch(html)
	if len(m) != 2 {
		return ""
	}
	return m[1]
}

func jsBoolField(html, name string) bool {
	re := regexp.MustCompile(name + `\s*:\s*(true|false)`)
	m := re.FindStringSubmatch(html)
	if len(m) != 2 {
		return false
	}
	return m[1] == "true"
}

func (t *Transport) fetchGuestSession(boardUID string) (mtsInfo, error) {
	pageOrigin := pageOriginFor(t.url)
	jar, _ := cookiejar.New(nil)
	client := &http.Client{
		Jar:     jar,
		Timeout: mtsHTTPTimeout,
		Transport: &http.Transport{
			DialContext:           transport.DialContext,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: mtsHTTPTimeout,
			ForceAttemptHTTP2:     true,
		},
	}

	pageURL := fmt.Sprintf("%s/boards/board/%s", pageOrigin, boardUID)
	req, err := http.NewRequest("GET", pageURL, nil)
	if err != nil {
		return mtsInfo{}, err
	}
	req.Header.Set("User-Agent", mtsUA)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	req.Header.Set("Accept-Language", "ru")
	resp, err := client.Do(req)
	if err != nil {
		return mtsInfo{}, err
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		// A deleted board answers 404 and never comes back under this link.
		return mtsInfo{}, fmt.Errorf("%w: board page status 404", errBoardGuestDenied)
	}
	if resp.StatusCode != 200 {
		return mtsInfo{}, fmt.Errorf("board page status %d", resp.StatusCode)
	}
	html := string(body)

	info := mtsInfo{
		boardUID:   boardUID,
		token:      jsStringField(html, "token"),
		clientUID:  jsStringField(html, "clientUID"),
		prefix:     jsStringField(html, "fePrefix"),
		signature:  jsStringField(html, "signature"),
		appDomain:  jsStringField(html, "appDomain"),
		wsDomain:   jsStringField(html, "wsDomain"),
		reserveWs:  jsStringField(html, "reserveWsDomain"),
		accessTok:  jsStringField(html, "boardAccessToken"),
		temporary:  jsBoolField(html, "temporary"),
		guestName:  randomGuestName(),
		pageOrigin: pageOrigin,
	}
	if info.boardUID == "" {
		if m := uuidRe.FindString(html); m != "" {
			info.boardUID = m
		}
	}
	if info.boardUID == "" {
		return mtsInfo{}, fmt.Errorf("board UID missing from page")
	}
	if info.token == "" || info.clientUID == "" || info.signature == "" {
		if accessDeniedRe.MatchString(html) {
			return mtsInfo{}, errBoardGuestDenied
		}
		return mtsInfo{}, fmt.Errorf("guest identity missing from page (token=%d clientUID=%d signature=%d)",
			len(info.token), len(info.clientUID), len(info.signature))
	}
	if info.appDomain == "" {
		info.appDomain = "my.mts-link.ru/boards"
	}
	if info.wsDomain == "" {
		info.wsDomain = mtsReserveWS
	}
	if info.reserveWs == "" {
		info.reserveWs = mtsReserveWS
	}
	// The board names the hosts it serves: the one that gives the document and the two the
	// channel runs on. None of them is the host the share link points at, so none of them is
	// in the table anyone wrote down, and the requests left straight from the node's own
	// address, which is the address the provider blocks. The document half worked and the
	// channel half did not, which is what a connection that carries traffic one way looks like.
	transport.RegisterCarrierHost("mts", info.appDomain)
	transport.RegisterCarrierHost("mts", info.wsDomain)
	transport.RegisterCarrierHost("mts", info.reserveWs)

	pods, err := t.fetchPods(client, info)
	if err != nil {
		utils.Debugf("[MTS] pod discovery failed (%v), falling back to pod 1", err)
	}
	info.pod = pods.pod
	info.reservePod = pods.reservePod

	return info, nil
}

type podInfo struct {
	pod        string
	reservePod string
}

func (t *Transport) fetchPods(client *http.Client, info mtsInfo) (podInfo, error) {
	fallback := podInfo{pod: "1", reservePod: "1"}
	payload, err := json.Marshal(map[string]string{"boardUID": info.boardUID})
	if err != nil {
		return fallback, err
	}
	u := "https://" + strings.TrimSuffix(info.appDomain, "/") + "/api/v2/board/pod/get"
	req, err := http.NewRequest("POST", u, bytes.NewReader(payload))
	if err != nil {
		return fallback, err
	}
	req.Header.Set("User-Agent", mtsUA)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Accept-Language", "ru")
	req.Header.Set("Origin", info.pageOrigin)
	req.Header.Set("Referer", fmt.Sprintf("%s/boards/board/%s", info.pageOrigin, info.boardUID))
	resp, err := client.Do(req)
	if err != nil {
		return fallback, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if resp.StatusCode != 200 {
		return fallback, fmt.Errorf("pod status %d", resp.StatusCode)
	}
	var out struct {
		Status     string `json:"status"`
		Pod        string `json:"pod"`
		ReservePod string `json:"reservePod"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return fallback, err
	}
	if out.Status != "success" && out.Pod == "" {
		return fallback, fmt.Errorf("pod status %q", out.Status)
	}
	if out.Pod == "" {
		out.Pod = "1"
	}
	if out.ReservePod == "" {
		out.ReservePod = "1"
	}
	return podInfo{pod: out.Pod, reservePod: out.ReservePod}, nil
}

func (t *Transport) connectLoop(boardUID string) {
	attempt := 0
	for {
		select {
		case <-t.done:
			return
		default:
		}

		t.EmitEvent(transport.EventConnecting, strconv.Itoa(attempt+1))

		if !transport.WaitConnectSlot(t.done) {
			return
		}
		info, err := t.fetchGuestSession(boardUID)
		permanent := errors.Is(err, errBoardGuestDenied)
		established := false
		// A closed board fails every check, and one line per attempt buries the sessions that
		// do work; the first tries and then every tenth say the same thing.
		quiet := permanent && attempt >= 2 && attempt%10 != 0
		if err != nil {
			if !quiet {
				utils.Debugf("[MTS] attempt %d: guest fetch failed: %v", attempt+1, err)
			}
		} else {
			utils.Debugf("[MTS] attempt %d: guest clientUID=%s pod=%q reserve=%q",
				attempt+1, shortStr(info.clientUID, 8), info.pod, info.reservePod)
			established, err = t.connectAndServe(attempt, info)
		}
		t.SetConnected(false)
		if established {
			t.RecordReconnect()
			attempt = 0
		}

		delay := reconnectBackoff(attempt)
		if permanent {
			delay = guestDeniedBackoff(attempt)
		}
		cause := "connection closed"
		if err != nil {
			cause = strings.ReplaceAll(err.Error(), "\n", " ")
			if !quiet {
				utils.Debugf("[MTS] attempt %d failed: %v", attempt+1, err)
			}
		}
		t.EmitEvent(transport.EventRetrying, fmt.Sprintf("%d|%d|%s|%s", attempt+1, int(delay.Seconds()), "mts_error", cause))

		wake := make(chan struct{})
		t.wakeMu.Lock()
		t.wakeChan = wake
		t.wakeMu.Unlock()

		select {
		case <-t.done:
			return
		case <-time.After(delay):
		case <-wake:
			utils.Debugf("[MTS] backoff wait cut short by ForceReconnect")
		}

		t.wakeMu.Lock()
		if t.wakeChan == wake {
			t.wakeChan = nil
		}
		t.wakeMu.Unlock()

		attempt++
		if attempt > mtsMaxAttempt {
			attempt = mtsMaxAttempt
		}
	}
}

// guestDeniedBackoff waits minutes, not seconds. A closed board is only cured by its owner
// reopening it, and a key that retries every five seconds keeps the shared connect gate busy with
// work that cannot succeed - which delays the carriers that could.
func guestDeniedBackoff(n int) time.Duration {
	if n < 1 {
		n = 1
	}
	shift := n - 1
	if shift > 5 {
		shift = 5
	}
	d := 30 * time.Second << uint(shift)
	if d > 15*time.Minute {
		d = 15 * time.Minute
	}
	d += time.Duration(mrand.Int63n(int64(d/8) + 1))
	return d
}

func reconnectBackoff(n int) time.Duration {
	if n < 1 {
		n = 1
	}
	shift := n - 1
	if shift > 3 {
		shift = 3
	}
	d := 500 * time.Millisecond * time.Duration(1<<uint(shift))
	if d > 5*time.Second {
		d = 5 * time.Second
	}
	d += time.Duration(mrand.Int63n(int64(d/2) + 1))
	return d
}

func (s *mtsSession) safeWrite(data []byte) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.Conn.SetWriteDeadline(time.Now().Add(mtsWriteDeadline)); err != nil {
		return err
	}
	if err := s.Conn.WriteMessage(websocket.TextMessage, data); err != nil {
		s.Conn.Close()
		return err
	}
	return nil
}

func (s *mtsSession) sendJSON(v map[string]interface{}) error {
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return s.safeWrite(payload)
}

func (t *Transport) connectAndServe(attempt int, info mtsInfo) (bool, error) {
	endpoints := []struct {
		base  string
		alias string
	}{
		{info.wsDomain, info.pod},
		{info.reserveWs, info.reservePod},
	}

	var lastErr error
	for _, ep := range endpoints {
		if ep.alias == "" {
			utils.Debugf("[MTS] skipping endpoint %s: no pod alias", ep.base)
			continue
		}
		established, err := t.dialAndServe(attempt, info, ep.base, ep.alias)
		if established {
			return true, err
		}
		lastErr = err
		if errors.Is(err, errMTSFatal) {
			return false, err
		}
		select {
		case <-t.done:
			return false, nil
		case <-t.forceChan:
		case <-time.After(time.Second):
		}
	}
	return false, lastErr
}

var errMTSFatal = fmt.Errorf("mts: board rejected the session")

func (t *Transport) dialAndServe(attempt int, info mtsInfo, base, alias string) (bool, error) {
	wsURL := fmt.Sprintf("%s/ws/%s?clientUID=%s&locale=ru", base, alias, info.clientUID)

	header := http.Header{}
	header.Set("User-Agent", mtsUA)
	header.Set("Origin", info.pageOrigin)
	header.Set("Accept-Language", "ru")

	dialer := websocket.Dialer{
		HandshakeTimeout: mtsDialTimeout,
		NetDialContext:   transport.DialContext,
	}
	utils.Debugf("[MTS] dial %s (attempt %d)", wsURL, attempt)
	conn, resp, err := dialer.Dial(wsURL, header)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		return false, fmt.Errorf("dial %s (http %d): %w", wsURL, status, err)
	}
	utils.Debugf("[MTS] WS connected: %s pod=%s", base, alias)

	sess := &mtsSession{Info: info, Conn: conn}
	t.session.Store(sess)
	defer conn.Close()
	defer t.session.CompareAndSwap(sess, nil)
	select {
	case <-t.done:
		return false, nil
	default:
	}

	if err := t.handshake(sess); err != nil {
		conn.Close()
		return false, err
	}

	_ = conn.SetReadDeadline(time.Time{})

	t.SetConnected(true)
	t.EmitEvent(transport.EventConnected, strconv.Itoa(attempt+1))
	select {
	case t.stashReady <- struct{}{}:
	default:
	}

	kaStop := make(chan struct{})
	utils.SafeGo("mts.ping", func() { t.pingLoop(sess, kaStop) })
	defer close(kaStop)

	for {
		select {
		case <-t.done:
			return true, nil
		default:
		}

		_ = conn.SetReadDeadline(time.Now().Add(mtsReadDeadline))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return true, fmt.Errorf("read: %w", err)
		}
		t.handleMessage(sess, msg)
	}
}

func (t *Transport) handshake(sess *mtsSession) error {
	conn := sess.Conn
	_ = conn.SetReadDeadline(time.Now().Add(mtsDialTimeout))

	if err := sess.sendJSON(map[string]interface{}{
		"type":             "init",
		"board_uid":        sess.Info.boardUID,
		"token":            sess.Info.token,
		"boardAccessToken": sess.Info.accessTok,
		"jwt":              "",
		"clientUID":        sess.Info.clientUID,
		"prefix":           sess.Info.prefix,
		"signature":        sess.Info.signature,
		"temporary":        sess.Info.temporary,
		"guestName":        sess.Info.guestName,
	}); err != nil {
		return fmt.Errorf("init: %w", err)
	}

	sessionUID, err := t.awaitSession(conn)
	if err != nil {
		return fmt.Errorf("init response: %w", err)
	}
	utils.Debugf("[MTS] session established: %s", shortStr(sessionUID, 8))

	if err := sess.sendJSON(map[string]interface{}{"type": "deskRequest", "desc_uid": sess.Info.boardUID}); err != nil {
		return fmt.Errorf("deskRequest: %w", err)
	}
	if err := sess.sendJSON(map[string]interface{}{"type": "boardLoaded"}); err != nil {
		return fmt.Errorf("boardLoaded: %w", err)
	}
	if err := sess.sendJSON(map[string]interface{}{"type": "boardUsersRequest"}); err != nil {
		return fmt.Errorf("boardUsersRequest: %w", err)
	}

	_ = conn.SetReadDeadline(time.Time{})
	sess.sessionUID.Store(&sessionUID)
	return nil
}

func (t *Transport) awaitSession(conn *websocket.Conn) (string, error) {
	deadline := time.Now().Add(mtsDialTimeout)
	for time.Now().Before(deadline) {
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return "", err
		}
		var env struct {
			Type       string `json:"type"`
			Status     string `json:"status"`
			SessionUID string `json:"sessionUID"`
		}
		if err := json.Unmarshal(msg, &env); err != nil {
			continue
		}
		switch env.Type {
		case "initResponse":
			if env.Status == "failed" {
				return "", errMTSFatal
			}
			if env.SessionUID == "" {
				return "", fmt.Errorf("initResponse without sessionUID")
			}
			return env.SessionUID, nil
		case "errorResponse":
			if env.Status == "failed" {
				return "", errMTSFatal
			}
		}
	}
	return "", fmt.Errorf("timed out waiting for initResponse")
}

func (t *Transport) sendCursor(sess *mtsSession, frame []byte) error {
	sessionUID := ""
	if p := sess.sessionUID.Load(); p != nil {
		sessionUID = *p
	}
	if sessionUID == "" {
		return fmt.Errorf("no sessionUID")
	}
	return sess.sendJSON(buildCursorMessage(sessionUID, sess.Info.guestName, sess.Info.token, frame))
}

// buildCursorMessage is the exact shape the board relays. Sender and receiver both go through it
// so a change on one side cannot silently diverge from the other.
func buildCursorMessage(sessionUID, guestName, token string, frame []byte) map[string]interface{} {
	return map[string]interface{}{
		"type":    "fast",
		"subtype": "view",
		"data": map[string]interface{}{
			"sessionUID": sessionUID,
			"name":       guestName,
			"login":      "",
			"token":      token,
			"cursorPosition": map[string]interface{}{
				"x": base64.StdEncoding.EncodeToString(frame),
				"y": mtsCursorY,
			},
			"viewPosition": map[string]interface{}{
				"viewportStartX": 0,
				"viewportStartY": 0,
				"viewportWidth":  1280,
				"viewportHeight": 720,
			},
		},
	}
}

// pingLoop keeps the board's view of this guest alive. A failed ping used to end the loop, which
// silently stopped all keepalives while the session still looked established, so the board
// eventually dropped us and only the read deadline noticed. It now reconnects instead.
func (t *Transport) pingLoop(sess *mtsSession, stop chan struct{}) {
	tick := time.NewTicker(mtsPingInterval)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.done:
			return
		case <-tick.C:
			if err := sess.sendJSON(map[string]interface{}{"type": "pingRequest"}); err != nil {
				utils.Debugf("[MTS] ping failed, forcing reconnect: %v", err)
				sess.Conn.Close()
				return
			}
		}
	}
}

var (
	viewFastMarker = []byte(`"subtype":"view"`)
	viewTypeMarker = []byte(`"type":"fast"`)
)

type mtsEnvelope struct {
	Type       string `json:"type"`
	Subtype    string `json:"subtype"`
	SessionUID string `json:"sessionUID"`
	Data       struct {
		SessionUID     string `json:"sessionUID"`
		CursorPosition struct {
			X json.RawMessage `json:"x"`
			Y float64         `json:"y"`
		} `json:"cursorPosition"`
	} `json:"data"`
}

func (t *Transport) handleMessage(sess *mtsSession, raw []byte) {
	encoded, sender, ok := parseCursorPayload(raw)
	if !ok {
		return
	}
	if mine := sess.sessionUID.Load(); mine != nil && sender == *mine {
		return
	}
	frame, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(frame) == 0 {
		return
	}

	t.deliver(frame, sender)
}

// parseCursorPayload pulls the base64 payload and its sender out of a board message, rejecting
// anything that is not a fast/view cursor update. Kept separate from handleMessage so the
// receive path can be exercised against real sender output.
func parseCursorPayload(raw []byte) (encoded, sender string, ok bool) {
	if !bytes.Contains(raw, viewTypeMarker) || !bytes.Contains(raw, viewFastMarker) {
		return "", "", false
	}
	var env mtsEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return "", "", false
	}
	if env.Type != "fast" || env.Subtype != "view" {
		return "", "", false
	}
	if len(env.Data.CursorPosition.X) == 0 {
		return "", "", false
	}
	if err := json.Unmarshal(env.Data.CursorPosition.X, &encoded); err != nil || encoded == "" {
		return "", "", false
	}
	sender = env.Data.SessionUID
	if sender == "" {
		sender = env.SessionUID
	}
	return encoded, sender, true
}

// decodeCursorFrame reverses the sender side of the wire: the base64 is unwrapped, an exit that
// expects compressed frames decompresses it, and a batch frame is expanded back into packets.
// A frame the exit cannot interpret is an error rather than a corrupt packet handed onwards.
func decodeCursorFrame(encoded string, expectCompressed bool) ([][]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("base64: %w", err)
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("empty frame")
	}
	if expectCompressed {
		raw, err = transport.Decompress(raw)
		if err != nil {
			return nil, fmt.Errorf("decompress: %w", err)
		}
	}
	if !transport.IsBatchFrame(raw) {
		return [][]byte{raw}, nil
	}
	packets, err := transport.DecodeBatch(raw)
	if err != nil {
		return nil, fmt.Errorf("batch: %w", err)
	}
	return packets, nil
}

func (t *Transport) deliver(frame []byte, sender string) {
	if transport.IsBatchFrame(frame) {
		packets, err := transport.DecodeBatch(frame)
		if err != nil {
			utils.Debugf("[MTS] batch decode error (%d bytes): %v", len(frame), err)
			return
		}
		for _, p := range packets {
			t.emit(p)
		}
		utils.Debugf("[MTS<-] batch from=%s packets=%d bytes=%d", shortStr(sender, 8), len(packets), len(frame))
		return
	}
	t.emit(frame)
	utils.Debugf("[MTS<-] packet from=%s bytes=%d", shortStr(sender, 8), len(frame))
}

func (t *Transport) emit(p []byte) {
	if len(p) == 0 {
		return
	}
	t.RecordReceive(len(p))
	t.onDataMu.RLock()
	cb := t.onData
	t.onDataMu.RUnlock()
	if cb != nil {
		cb(p)
	}
}

func shortStr(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
