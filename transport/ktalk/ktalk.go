package ktalk

import (
	crand "crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/ktalktls"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

const (
	ktalkUserAgent  = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36"
	dataPrefix      = "OFX1."
	heartbeatPrefix = "OFXH."
	writeTimeout    = 20 * time.Second
	maxPendingBytes = 4 << 20
	maxFlushBatch   = 4
)

var ktalkHTTP = sync.OnceValue(func() *http.Transport {
	tr := transport.ProtectedHTTPTransport()
	tr.TLSClientConfig = ktalktls.Config()
	return tr
})

type Transport struct {
	*transport.BaseTransport

	roomURL string
	origin  string
	room    string

	chunkBytes   int
	flushMs      time.Duration
	maxMsgPerSec int
	readTimeout  time.Duration
	xmppDomain   string
	mucDomain    string
	displayName  string
	secret       string
	sid          string

	mu           sync.Mutex
	conn         *websocket.Conn
	joined       bool
	nick         string
	seq          uint64
	lastSeq      map[string]uint64
	hbSeen       map[string]time.Time
	everHeard    bool
	pending      [][]byte
	pendingLen   int
	sentAt       []time.Time
	flushTimer   *time.Timer
	roomJID      string
	confID       string
	token        string
	cookieHeader string
	jar          *cookiejar.Jar

	writeMu  sync.Mutex
	flushCh  chan struct{}
	attempt  atomic.Int32
	redialMu sync.Mutex
}

func NewTransport(roomURL string, params map[string]interface{}, config transport.TransportConfig) *Transport {
	t := &Transport{
		BaseTransport: transport.NewBaseTransport(config),
		roomURL:       strings.TrimSpace(roomURL),
		chunkBytes:    128 << 10,
		flushMs:       5 * time.Millisecond,
		maxMsgPerSec:  40,
		readTimeout:   20 * time.Second,
		xmppDomain:    "meet.jitsi",
		mucDomain:     "muc.meet.jitsi",
		lastSeq:       map[string]uint64{},
		hbSeen:        map[string]time.Time{},
		flushCh:       make(chan struct{}, 1),
		sid:           randomID(10),
		secret:        randomIDUpper(15),
	}
	t.applyParams(params)
	if t.displayName == "" {
		t.displayName = "OpenFlux " + randomID(4)
	}
	return t
}

func (t *Transport) applyParams(params map[string]interface{}) {
	str := func(key string) string {
		v, _ := params[key].(string)
		return v
	}
	num := func(key string, def, lo, hi int) int {
		s := str(key)
		if s == "" {
			return def
		}
		n, err := strconv.Atoi(s)
		if err != nil {
			return def
		}
		if n < lo {
			return lo
		}
		if n > hi {
			return hi
		}
		return n
	}
	t.chunkBytes = num("chunkBytes", t.chunkBytes, 4096, 128<<10)
	t.maxMsgPerSec = num("maxMsgPerSec", t.maxMsgPerSec, 5, 200)
	if ms := num("flushMs", int(t.flushMs/time.Millisecond), 1, 100); ms > 0 {
		t.flushMs = time.Duration(ms) * time.Millisecond
	}
	if ms := num("readTimeoutMs", int(t.readTimeout/time.Millisecond), 5000, 120000); ms > 0 {
		t.readTimeout = time.Duration(ms) * time.Millisecond
	}
	if v := str("xmppDomain"); v != "" {
		t.xmppDomain = v
	}
	if v := str("mucDomain"); v != "" {
		t.mucDomain = v
	}
	t.displayName = str("name")
}

func (t *Transport) Start() error {
	u, err := url.Parse(t.roomURL)
	if err != nil || u.Scheme != "https" || u.User != nil || !strings.HasSuffix(strings.ToLower(u.Hostname()), ".ktalk.ru") || (u.Port() != "" && u.Port() != "443") {
		return fmt.Errorf("ktalk: a room link is required: https://<host>.ktalk.ru/<room>")
	}
	t.origin = u.Scheme + "://" + u.Host
	t.room = strings.Trim(u.Path, "/")
	if i := strings.LastIndexByte(t.room, '/'); i >= 0 {
		t.room = t.room[i+1:]
	}
	if t.room == "" {
		return fmt.Errorf("ktalk: a room link is required: https://<host>.ktalk.ru/<room>")
	}
	if err := t.BaseTransport.Start(); err != nil {
		return err
	}
	utils.SafeGo("ktalk.writer", t.writerLoop)
	utils.SafeGo("ktalk.keepalive", t.keepAliveLoop)
	t.connect()
	return nil
}

func (t *Transport) Stop() error {
	t.BaseTransport.Stop()
	t.mu.Lock()
	conn := t.conn
	t.conn = nil
	t.joined = false
	t.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
	return nil
}

func (t *Transport) Send(data []byte) error {
	if !t.IsConnected() {
		return errors.New("transport not connected")
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	t.mu.Lock()
	if t.pendingLen+len(cp) > maxPendingBytes {
		t.mu.Unlock()
		return errors.New("ktalk: write buffer full")
	}
	t.pending = append(t.pending, cp)
	t.pendingLen += len(cp)
	t.mu.Unlock()
	t.RecordSend(len(data))
	t.signalFlush()
	return nil
}

func (t *Transport) signalFlush() {
	select {
	case t.flushCh <- struct{}{}:
	default:
	}
}

func (t *Transport) connect() {
	if !t.IsRunning() {
		return
	}
	utils.SafeGo("ktalk.connect", func() {
		if !transport.WaitConnectSlot(t.Done()) {
			return
		}
		t.EmitEvent(transport.EventConnecting, strconv.Itoa(int(t.attempt.Load())+1))
		if err := t.join(); err != nil {
			utils.Debugf("[KTALK] join: %v", err)
			t.scheduleReconnect(err)
			return
		}
		t.attempt.Store(0)
		t.EmitEvent(transport.EventConnected, "")
	})
}

func (t *Transport) join() error {
	origin, room := t.origin, t.room
	host := strings.ToLower(hostOf(origin))
	if strings.HasSuffix(host, ".ktalk.ru") {
		transport.RegisterCarrierHost("ktalk", host)
	}
	if t.jar == nil {
		jar, err := cookiejar.New(nil)
		if err != nil {
			return err
		}
		t.jar = jar
	}
	client := &http.Client{Jar: t.jar, Timeout: 20 * time.Second, Transport: ktalkHTTP(), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	if !transport.WaitHostSlot(host, t.Done()) {
		return errors.New("transport stopped")
	}
	infoReq, err := http.NewRequest("GET", origin+"/api/rooms/"+url.PathEscape(room), nil)
	if err != nil {
		return err
	}
	infoReq.Header.Set("Accept", "application/json")
	infoReq.Header.Set("User-Agent", ktalkUserAgent)
	infoReq.Header.Set("Origin", origin)
	infoResp, err := client.Do(infoReq)
	if err != nil {
		return err
	}
	infoBody, _ := io.ReadAll(io.LimitReader(infoResp.Body, 1<<20))
	infoResp.Body.Close()
	if infoResp.StatusCode != http.StatusOK {
		return fmt.Errorf("room: http %d", infoResp.StatusCode)
	}
	var roomInfo struct {
		ConferenceID   string `json:"conferenceId"`
		AllowAnonymous *bool  `json:"allowAnonymous"`
	}
	if err := json.Unmarshal(infoBody, &roomInfo); err != nil {
		return fmt.Errorf("room: %w", err)
	}
	if roomInfo.ConferenceID == "" {
		return errors.New("room: no conferenceId")
	}
	if roomInfo.AllowAnonymous != nil && !*roomInfo.AllowAnonymous {
		return errors.New("room is closed for guests")
	}

	authBody, _ := json.Marshal(map[string]interface{}{
		"name":            t.displayName,
		"anonymousSecret": t.secret,
		"consentOnCreate": true,
	})
	authReq, err := http.NewRequest("POST", origin+"/api/authorize/session", strings.NewReader(string(authBody)))
	if err != nil {
		return err
	}
	authReq.Header.Set("Accept", "application/json")
	authReq.Header.Set("Content-Type", "application/json")
	authReq.Header.Set("User-Agent", ktalkUserAgent)
	authReq.Header.Set("Origin", origin)
	authResp, err := client.Do(authReq)
	if err != nil {
		return err
	}
	authRaw, _ := io.ReadAll(io.LimitReader(authResp.Body, 1<<20))
	authResp.Body.Close()
	if authResp.StatusCode != http.StatusOK {
		return fmt.Errorf("authorize: http %d", authResp.StatusCode)
	}
	var auth struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(authRaw, &auth); err != nil || auth.Token == "" {
		return errors.New("authorize: no token")
	}

	cookieHeader := ""
	if u, err := url.Parse(origin + "/"); err == nil {
		var parts []string
		for _, c := range t.jar.Cookies(u) {
			parts = append(parts, c.Name+"="+c.Value)
		}
		cookieHeader = strings.Join(parts, "; ")
	}

	wsURL := "wss" + strings.TrimPrefix(origin, "https") + "/jitsi/xmpp-websocket?room=" +
		url.QueryEscape(roomInfo.ConferenceID) + "&sessionToken=" + url.QueryEscape(auth.Token)
	if strings.HasPrefix(origin, "http://") {
		wsURL = "ws" + strings.TrimPrefix(origin, "http") + "/jitsi/xmpp-websocket?room=" +
			url.QueryEscape(roomInfo.ConferenceID) + "&sessionToken=" + url.QueryEscape(auth.Token)
	}

	dialer := websocket.Dialer{
		HandshakeTimeout: 15 * time.Second,
		NetDialContext:   transport.DialContext,
		TLSClientConfig:  ktalktls.Config(),
	}
	headers := http.Header{}
	headers.Set("Origin", origin)
	headers.Set("User-Agent", ktalkUserAgent)
	headers.Set("Sec-WebSocket-Protocol", "xmpp")
	if cookieHeader != "" {
		headers.Set("Cookie", cookieHeader)
	}
	conn, resp, err := dialer.Dial(wsURL, headers)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
			if resp.Body != nil {
				resp.Body.Close()
			}
		}
		return fmt.Errorf("xmpp websocket (http %d): %w", status, err)
	}

	roomJID := roomInfo.ConferenceID + "@" + t.mucDomain
	nick := "ofx" + randomID(8)
	if err := t.handshake(conn, roomJID, nick); err != nil {
		_ = conn.Close()
		return err
	}

	t.mu.Lock()
	t.conn = conn
	t.joined = true
	t.nick = nick
	t.roomJID = roomJID
	t.confID = roomInfo.ConferenceID
	t.token = auth.Token
	t.cookieHeader = cookieHeader
	t.mu.Unlock()
	t.SetConnected(true)
	utils.SafeGo("ktalk.reader", func() { t.readLoop(conn) })
	return nil
}

func (t *Transport) handshake(conn *websocket.Conn, roomJID, nick string) error {
	_ = conn.SetReadDeadline(time.Now().Add(20 * time.Second))
	defer conn.SetReadDeadline(time.Time{})
	stage := "stream1"
	bindID := "bind-" + t.sid
	if err := t.writeText(conn, openStanza(t.xmppDomain)); err != nil {
		return err
	}
	rx := ""
	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		rx += string(msg)
		for {
			elem, rest, ok := nextElement(rx)
			if !ok {
				rx = rest
				break
			}
			rx = rest
			switch {
			case strings.HasPrefix(elem, "<features"):
				if stage == "stream1" {
					if err := t.writeText(conn, authStanza()); err != nil {
						return err
					}
					stage = "auth"
				} else if stage == "stream2" {
					if err := t.writeText(conn, bindStanza(bindID)); err != nil {
						return err
					}
					stage = "bind"
				}
			case strings.HasPrefix(elem, "<success"):
				if err := t.writeText(conn, openStanza(t.xmppDomain)); err != nil {
					return err
				}
				stage = "stream2"
			case strings.HasPrefix(elem, "<failure"), strings.HasPrefix(elem, "<error"):
				return fmt.Errorf("xmpp: %s", strings.TrimSpace(elem))
			case strings.HasPrefix(elem, "<iq"):
				if elementAttr(elem, "id") == bindID {
					if err := t.writeText(conn, presenceStanza(roomJID, nick)); err != nil {
						return err
					}
					stage = "presence"
				}
			case strings.HasPrefix(elem, "<presence"):
				if stage == "presence" && strings.HasSuffix(elementAttr(elem, "from"), "/"+nick) {
					return nil
				}
			case strings.HasPrefix(elem, "<close"):
				return errors.New("xmpp stream closed")
			}
		}
		if len(rx) > 1<<20 {
			rx = ""
		}
	}
}

func (t *Transport) readLoop(conn *websocket.Conn) {
	rx := ""
	for t.IsRunning() {
		_ = conn.SetReadDeadline(time.Now().Add(t.readTimeout))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			t.dropConn(conn, err)
			return
		}
		rx += string(msg)
		for {
			elem, rest, ok := nextElement(rx)
			if !ok {
				rx = rest
				break
			}
			rx = rest
			switch {
			case strings.HasPrefix(elem, "<message"):
				t.handleMessage(elem)
			case strings.HasPrefix(elem, "<close"):
				t.dropConn(conn, errors.New("xmpp stream closed"))
				return
			}
		}
		if len(rx) > 1<<20 {
			rx = ""
		}
	}
}

func (t *Transport) handleMessage(elem string) {
	body := xmlUnescape(elementText(elem, "body"))
	if body == "" {
		return
	}
	if strings.HasPrefix(body, heartbeatPrefix) {
		rest := body[len(heartbeatPrefix):]
		sid, _, ok := strings.Cut(rest, ".")
		if !ok || sid == t.sid {
			return
		}
		t.mu.Lock()
		t.hbSeen[sid] = time.Now()
		t.everHeard = true
		t.mu.Unlock()
		return
	}
	if !strings.HasPrefix(body, dataPrefix) {
		return
	}
	rest := body[len(dataPrefix):]
	sid, rest, ok := strings.Cut(rest, ".")
	if !ok {
		return
	}
	seqStr, b64, ok := strings.Cut(rest, ".")
	if !ok {
		return
	}
	seq, err := strconv.ParseUint(seqStr, 10, 64)
	if err != nil || seq == 0 {
		return
	}
	if sid == t.sid {
		return
	}
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return
	}
	segments := splitSegmentsStrict(raw)
	if len(segments) == 0 {
		return
	}
	t.mu.Lock()
	prev, seen := t.lastSeq[sid]
	if seen && seq <= prev {
		t.mu.Unlock()
		return
	}
	t.lastSeq[sid] = seq
	t.mu.Unlock()

	for _, seg := range segments {
		t.RecordReceive(len(seg))
		t.CallReceive(seg)
	}
}

func (t *Transport) writerLoop() {
	ticker := time.NewTicker(t.flushMs)
	defer ticker.Stop()
	for {
		select {
		case <-t.Done():
			return
		case <-ticker.C:
		case <-t.flushCh:
		}
		t.flush()
	}
}

func (t *Transport) flush() {
	for sent := 0; sent < maxFlushBatch; sent++ {
		t.mu.Lock()
		if t.pendingLen == 0 {
			t.mu.Unlock()
			return
		}
		conn := t.conn
		joined := t.joined
		now := time.Now()
		for len(t.sentAt) > 0 && now.Sub(t.sentAt[0]) > time.Second {
			t.sentAt = t.sentAt[1:]
		}
		if len(t.sentAt) >= t.maxMsgPerSec {
			t.mu.Unlock()
			t.scheduleFlush(50 * time.Millisecond)
			return
		}
		if conn == nil || !joined {
			t.mu.Unlock()
			return
		}
		segments, total := peekSegments(t.pending, t.chunkBytes)
		if len(segments) == 0 {
			t.mu.Unlock()
			return
		}
		payload := frameSegments(segments)
		t.seq++
		seq := t.seq
		roomJID := t.roomJID
		t.sentAt = append(t.sentAt, now)
		t.mu.Unlock()

		stanza := groupchatStanza(roomJID, dataPrefix+t.sid+"."+strconv.FormatUint(seq, 10)+"."+base64.StdEncoding.EncodeToString(payload))
		if err := t.writeText(conn, stanza); err != nil {
			t.dropConn(conn, err)
			return
		}
		t.mu.Lock()
		t.pending = consumeSegments(t.pending, total)
		t.pendingLen -= total
		t.mu.Unlock()
	}
	t.scheduleFlush(time.Millisecond)
}

func (t *Transport) scheduleFlush(d time.Duration) {
	t.mu.Lock()
	if t.flushTimer != nil {
		t.mu.Unlock()
		return
	}
	t.flushTimer = time.AfterFunc(d, func() {
		t.mu.Lock()
		t.flushTimer = nil
		t.mu.Unlock()
		t.signalFlush()
	})
	t.mu.Unlock()
}

func (t *Transport) writeText(conn *websocket.Conn, s string) error {
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
	return conn.WriteMessage(websocket.TextMessage, []byte(s))
}

func (t *Transport) keepAliveLoop() {
	ping := time.NewTicker(8 * time.Second)
	defer ping.Stop()
	hb := time.NewTicker(10 * time.Second)
	defer hb.Stop()
	pingID := 0
	for {
		select {
		case <-t.Done():
			return
		case <-ping.C:
			t.mu.Lock()
			conn := t.conn
			joined := t.joined
			t.mu.Unlock()
			if conn == nil || !joined {
				continue
			}
			pingID++
			if err := t.writeText(conn, pingStanza(t.xmppDomain, "ping-"+strconv.Itoa(pingID))); err != nil {
				t.dropConn(conn, err)
			}
		case <-hb.C:
			t.mu.Lock()
			conn := t.conn
			joined := t.joined
			roomJID := t.roomJID
			now := time.Now()
			for k, at := range t.hbSeen {
				if now.Sub(at) > time.Minute {
					delete(t.hbSeen, k)
				}
			}
			peers := len(t.hbSeen)
			everHeard := t.everHeard
			t.mu.Unlock()
			if conn == nil || !joined {
				continue
			}
			body := heartbeatPrefix + t.sid + "." + strconv.FormatInt(now.UnixMilli(), 10)
			if err := t.writeText(conn, groupchatStanza(roomJID, body)); err != nil {
				t.dropConn(conn, err)
				continue
			}
			if peers == 0 && everHeard {
				utils.Debugf("[KTALK] room silent: no peer heartbeats")
			}
		}
	}
}

func (t *Transport) dropConn(conn *websocket.Conn, cause error) {
	t.mu.Lock()
	if t.conn != conn {
		t.mu.Unlock()
		return
	}
	t.conn = nil
	t.joined = false
	t.mu.Unlock()
	t.SetConnected(false)
	_ = conn.Close()
	utils.Debugf("[KTALK] connection dropped: %v", cause)
	t.scheduleReconnect(cause)
}

func (t *Transport) scheduleReconnect(cause error) {
	if !t.IsRunning() {
		return
	}
	t.redialMu.Lock()
	defer t.redialMu.Unlock()
	attempt := t.attempt.Add(1)
	if int(attempt) >= t.GetConfig().MaxReconnectAttempts {
		return
	}
	d := reconnectBackoff(int(attempt))
	t.EmitEvent(transport.EventRetrying, fmt.Sprintf("%d|%d|dropped|%s", attempt+1, int(d.Seconds()), strings.ReplaceAll(cause.Error(), "\n", " ")))
	select {
	case <-time.After(d):
	case <-t.Done():
		return
	}
	if !t.IsRunning() {
		return
	}
	t.RecordReconnect()
	t.connect()
}

func reconnectBackoff(n int) time.Duration {
	if n < 1 {
		n = 1
	}
	shift := n - 1
	if shift > 5 {
		shift = 5
	}
	d := 500 * time.Millisecond * time.Duration(1<<uint(shift))
	if d > 15*time.Second {
		d = 15 * time.Second
	}
	return d + time.Duration(rand.Int63n(int64(d/2)+1))
}

func hostOf(origin string) string {
	u, err := url.Parse(origin)
	if err != nil {
		return ""
	}
	return u.Hostname()
}

func randomID(n int) string {
	return randomFrom(n, "abcdefghijklmnopqrstuvwxyz0123456789")
}

func randomIDUpper(n int) string {
	return randomFrom(n, "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")
}

func randomFrom(n int, alphabet string) string {
	b := make([]byte, n)
	if _, err := crand.Read(b); err != nil {
		for i := range b {
			b[i] = byte(rand.Intn(256))
		}
	}
	for i := range b {
		b[i] = alphabet[int(b[i])%len(alphabet)]
	}
	return string(b)
}

func peekSegments(pending [][]byte, limit int) ([][]byte, int) {
	var out [][]byte
	total := 0
	for _, p := range pending {
		if total >= limit {
			break
		}
		room := limit - total
		if len(p) <= room {
			out = append(out, p)
			total += len(p)
		} else {
			out = append(out, p[:room])
			total += room
			break
		}
	}
	return out, total
}

func consumeSegments(pending [][]byte, n int) [][]byte {
	for n > 0 && len(pending) > 0 {
		if len(pending[0]) <= n {
			n -= len(pending[0])
			pending = pending[1:]
		} else {
			pending[0] = pending[0][n:]
			n = 0
		}
	}
	return pending
}

func frameSegments(segments [][]byte) []byte {
	size := 0
	for _, s := range segments {
		size += 4 + len(s)
	}
	out := make([]byte, size)
	off := 0
	for _, s := range segments {
		binary.BigEndian.PutUint32(out[off:], uint32(len(s)))
		off += 4
		copy(out[off:], s)
		off += len(s)
	}
	return out
}

func splitSegments(raw []byte) [][]byte {
	var out [][]byte
	for off := 0; off+4 <= len(raw); {
		n := int(binary.BigEndian.Uint32(raw[off:]))
		off += 4
		if n == 0 || off+n > len(raw) {
			break
		}
		out = append(out, raw[off:off+n])
		off += n
	}
	return out
}

func splitSegmentsStrict(raw []byte) [][]byte {
	var out [][]byte
	off := 0
	for off+4 <= len(raw) {
		n := int(binary.BigEndian.Uint32(raw[off:]))
		off += 4
		if n == 0 || off+n > len(raw) {
			return nil
		}
		out = append(out, raw[off:off+n])
		off += n
	}
	if off != len(raw) {
		return nil
	}
	return out
}
