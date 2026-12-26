package dion

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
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
	"github.com/pion/webrtc/v4"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

const (
	dionOrigin  = "https://dion.vc"
	dionUA      = "Mozilla/5.0 (Linux; Android 15; Pixel 9) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/153.0.0.0 Mobile Safari/537.36"
	dionProduct = "6.30.3"

	defaultGateway = "https://api.dion.vc"
	defaultSocket  = "wss://sockets-pool.dion.vc/wss"
	defaultChats   = "https://chats-api.dion.vc"

	envsURL = dionOrigin + "/platform/envs.json"

	maxAttempts = 10

	dionPingInterval = 25 * time.Second
	dionReadDeadline = 90 * time.Second
	dionWriteTimeout = 10 * time.Second
	dionDialTimeout  = 15 * time.Second
	dionHTTPTimeout  = 20 * time.Second
)

var dionMinInterval = envDurationMs("OPENFLUX_DION_MIN_INTERVAL_MS", 30)

var (
	errEventGone = errors.New("dion: the event is not available")
	errAuthGone  = errors.New("dion: the guest session was rejected")
)

type hosts struct {
	gateway string
	socket  string
	chats   string
}

type session struct {
	client     *http.Client
	hosts      hosts
	eventID    string
	userID     string
	chatID     string
	cryptoID   string
	aead       cipher.AEAD
	chats      *websocket.Conn
	conference *websocket.Conn
	ice        []webrtc.ICEServer
	tag        string
	linkSeq    int
	writeMu    sync.Mutex
	linkMu     sync.Mutex
	link       *dcLink
	ready      chan struct{}
}

func (s *session) currentLink() *dcLink {
	s.linkMu.Lock()
	defer s.linkMu.Unlock()
	return s.link
}

func (s *session) setLink(l *dcLink) {
	s.linkMu.Lock()
	old := s.link
	s.link = l
	s.linkMu.Unlock()
	if old != nil && old != l {
		old.close()
	}
}

type Transport struct {
	*transport.BaseTransport

	eventURL  string
	guestName string
	isExit    bool
	opts      Options

	done      chan struct{}
	closeOnce sync.Once

	wakeMu sync.Mutex
	wake   chan struct{}

	session atomic.Pointer[session]

	onDataMu sync.RWMutex
	onData   func([]byte)

	frameMu  sync.Mutex
	frameSrc func(max int) [][]byte
	pullStop chan struct{}
	started  bool
}

func (t *Transport) SetFrameSource(src func(max int) [][]byte) {
	t.frameMu.Lock()
	t.frameSrc = src
	start := src != nil && t.started && t.pullStop == nil
	var stop chan struct{}
	if start {
		t.pullStop = make(chan struct{})
		stop = t.pullStop
	}
	t.frameMu.Unlock()
	if start {
		utils.SafeGo("dion.pull", func() { t.pullLoop(stop) })
	}
}

func (t *Transport) startPull() {
	t.frameMu.Lock()
	if t.frameSrc == nil || t.pullStop != nil {
		t.frameMu.Unlock()
		return
	}
	t.pullStop = make(chan struct{})
	stop := t.pullStop
	t.frameMu.Unlock()
	utils.SafeGo("dion.pull", func() { t.pullLoop(stop) })
}

func (t *Transport) pullLoop(stop chan struct{}) {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
		if !t.IsConnected() {
			continue
		}
		t.frameMu.Lock()
		src := t.frameSrc
		t.frameMu.Unlock()
		if src == nil {
			continue
		}
		frames := src(8)
		for _, f := range frames {
			if err := t.Send(f); err != nil {
				utils.Debugf("[DION] pull send lane=%d: %v", t.opts.Lane, err)
				break
			}
		}
	}
}

func NewTransport(rawURL string, config transport.TransportConfig, isExit bool) *Transport {
	t, _ := newTransportWithOptions(rawURL, config, isExit, Options{})
	return t
}

func newTransportWithOptions(rawURL string, config transport.TransportConfig, isExit bool, opts Options) (*Transport, error) {
	opts = opts.normalized()
	if err := opts.validate(isExit); err != nil {
		return nil, err
	}
	t := &Transport{
		BaseTransport: transport.NewBaseTransport(config),
		eventURL:      rawURL,
		isExit:        isExit,
		opts:          opts,
		guestName:     "Гость " + randHex(4),
		done:          make(chan struct{}),
	}
	return t, nil
}

func NewClientTransport(rawURL string, config transport.TransportConfig, params map[string]interface{}, isExit bool) (transport.Transport, error) {
	opts, err := OptionsFromParams(params)
	if err != nil {
		return nil, err
	}
	if err := opts.validate(isExit); err != nil {
		return nil, err
	}
	if opts.Guests == 1 && opts.Lane <= 1 {
		return newTransportWithOptions(rawURL, config, isExit, opts)
	}
	lanes := make([]*Transport, 0, opts.Guests)
	wireLanes := make([]transport.Transport, 0, opts.Guests)
	for i := 1; i <= opts.Guests; i++ {
		lo := opts
		lo.Lane = i
		tr, err := newTransportWithOptions(rawURL, config, isExit, lo)
		if err != nil {
			return nil, err
		}
		lanes = append(lanes, tr)
		wireLanes = append(wireLanes, tr)
	}
	return newMultiTransport(lanes, wireLanes), nil
}

func (t *Transport) Start() error {
	if err := t.opts.validate(t.isExit); err != nil {
		return err
	}
	if extractSlug(t.eventURL) == "" {
		return fmt.Errorf("dion: invalid event link")
	}
	if err := t.BaseTransport.Start(); err != nil {
		return err
	}

	t.closeOnce = sync.Once{}
	t.done = make(chan struct{})
	t.frameMu.Lock()
	t.started = true
	t.frameMu.Unlock()
	t.startPull()
	utils.SafeGo("dion.connect", t.connectLoop)
	return nil
}

func (t *Transport) Stop() error {
	t.closeOnce.Do(func() { close(t.done) })
	t.frameMu.Lock()
	t.started = false
	stop := t.pullStop
	t.pullStop = nil
	t.frameMu.Unlock()
	if stop != nil {
		close(stop)
	}

	if s := t.session.Load(); s != nil {
		s.close()
	}
	t.SetConnected(false)
	return t.BaseTransport.Stop()
}

func (t *Transport) ForceReconnect() {
	if s := t.session.Load(); s != nil {
		s.close()
	}
	t.wakeMu.Lock()
	wake := t.wake
	t.wake = nil
	t.wakeMu.Unlock()
	if wake != nil {
		close(wake)
	}
}

func (t *Transport) Send(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	s := t.session.Load()
	if s == nil {
		return errors.New("dion: data channel is not open")
	}
	link := s.currentLink()
	if link == nil || !link.isOpen() {
		return errors.New("dion: data channel is not open")
	}
	if err := link.send(data); err != nil {
		link.close()
		return err
	}
	t.RecordSend(len(data))
	return nil
}

func (t *Transport) Receive(cb func([]byte)) {
	t.onDataMu.Lock()
	t.onData = cb
	t.onDataMu.Unlock()
}

func (t *Transport) IsConnected() bool {
	s := t.session.Load()
	if s == nil {
		return false
	}
	link := s.currentLink()
	return link != nil && link.isOpen() && t.BaseTransport.IsConnected()
}

func (s *session) close() {
	if link := s.currentLink(); link != nil {
		link.close()
	}
	if s.chats != nil {
		s.chats.Close()
	}
	if s.conference != nil {
		s.conference.Close()
	}
}

func (t *Transport) connectLoop() {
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

		s, err := t.connect()
		if err == nil {
			t.session.Store(s)
			select {
			case <-t.done:
				s.close()
				t.session.CompareAndSwap(s, nil)
				return
			default:
			}
			err = t.serve(s, attempt)
			if t.BaseTransport.IsConnected() {
				attempt = 0
			}
			t.SetConnected(false)
			t.session.CompareAndSwap(s, nil)
			s.close()
		}

		select {
		case <-t.done:
			return
		default:
		}
		if err != nil {
			utils.Debugf("[DION] attempt %d failed: %v", attempt+1, err)
		}

		delay := connectBackoff(attempt, errors.Is(err, errEventGone))
		t.EmitEvent(transport.EventRetrying, fmt.Sprintf("%d|%d|dion_error|%s", attempt+1, int(delay.Seconds()), sanitize(err)))

		t.wakeMu.Lock()
		wake := make(chan struct{})
		t.wake = wake
		t.wakeMu.Unlock()

		select {
		case <-t.done:
			return
		case <-time.After(delay):
		case <-wake:
		}

		t.wakeMu.Lock()
		if t.wake == wake {
			t.wake = nil
		}
		t.wakeMu.Unlock()

		attempt++
		if attempt > maxAttempts {
			attempt = maxAttempts
		}
	}
}

func connectBackoff(n int, permanent bool) time.Duration {
	if n < 1 {
		n = 1
	}
	shift := n - 1
	if shift > 4 {
		shift = 4
	}
	base := 500 * time.Millisecond
	if permanent {
		base = 30 * time.Second
	}
	d := base * time.Duration(1<<uint(shift))
	if !permanent && d > 10*time.Second {
		d = 10 * time.Second
	}
	if permanent && d > 5*time.Minute {
		d = 5 * time.Minute
	}
	return d + time.Duration(mrand.Int63n(int64(d/4)+1))
}

func sanitize(err error) string {
	if err == nil {
		return ""
	}
	return strings.ReplaceAll(err.Error(), "\n", " ")
}

func (t *Transport) connect() (*session, error) {
	slug := extractSlug(t.eventURL)
	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, err
	}
	client := &http.Client{
		Jar:     jar,
		Timeout: dionHTTPTimeout,
		Transport: &http.Transport{
			DialContext:           transport.DialContext,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: dionHTTPTimeout,
			ForceAttemptHTTP2:     true,
		},
	}

	h := loadHosts(client, t.opts.Hosts)
	transport.RegisterCarrierHost("dion", "dion.vc")
	transport.RegisterCarrierHost("dion", hostOf(h.gateway))
	transport.RegisterCarrierHost("dion", hostOf(h.chats))
	transport.RegisterCarrierHost("dion", hostOf(h.socket))

	ev, err := resolveEvent(client, h.gateway, slug)
	if err != nil {
		return nil, err
	}
	if ev.Status != "" && ev.Status != "active" {
		return nil, fmt.Errorf("%w: status %q", errEventGone, ev.Status)
	}

	if err := registerGuest(client, h.gateway, t.guestName, ev.ID); err != nil {
		return nil, err
	}

	s := &session{client: client, hosts: h, eventID: ev.ID, userID: whoami(client, h.gateway), tag: randHex(16)}

	cryptoID, aead, err := newCryptoSession(client, h.chats)
	if err != nil {
		return nil, err
	}
	s.cryptoID = cryptoID
	s.aead = aead

	conf, chatID, err := joinConference(client, h, s)
	if err != nil {
		return nil, err
	}
	s.conference = conf
	s.chatID = chatID

	chats, err := openChats(client, h.chats, cryptoID, aead)
	if err != nil {
		s.close()
		return nil, err
	}
	s.chats = chats
	return s, nil
}

func loadHosts(client *http.Client, override *HostOverride) hosts {
	h := hosts{gateway: defaultGateway, socket: defaultSocket, chats: defaultChats}
	envURL := envsURL
	if override != nil {
		if override.Gateway != "" {
			h.gateway = strings.TrimRight(override.Gateway, "/")
		}
		if override.Socket != "" {
			h.socket = override.Socket
		}
		if override.Chats != "" {
			h.chats = strings.TrimRight(override.Chats, "/")
		}
		if override.Envs != "" {
			envURL = override.Envs
		} else if override.Gateway != "" {
			envURL = ""
		}
	}
	if envURL == "" {
		return h
	}
	status, body, err := httpJSON(client, http.MethodGet, envURL, nil, nil)
	if err != nil || status != http.StatusOK {
		return h
	}
	var env map[string]interface{}
	if err := json.Unmarshal(body, &env); err != nil {
		return h
	}
	if v, ok := env["DION_PLATFORM_GATEWAY_API_HOST"].(string); ok && v != "" {
		h.gateway = strings.TrimRight(v, "/")
	}
	if v, ok := env["DION_PLATFORM_SOCKET_API_HOST"].(string); ok && v != "" {
		h.socket = v
	}
	if v, ok := env["DION_PLATFORM_CRYPTO_API_HOST"].(string); ok && v != "" {
		h.chats = strings.TrimRight(v, "/")
	}
	return h
}

func hostOf(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return raw
	}
	return u.Host
}

type eventInfo struct {
	ID     string   `json:"id"`
	Slug   string   `json:"slug"`
	Status string   `json:"status"`
	Params []string `json:"params"`
}

func resolveEvent(client *http.Client, gateway, slug string) (eventInfo, error) {
	var ev eventInfo
	status, body, err := httpJSON(client, http.MethodGet, gateway+"/conference/v2/events/slug/"+url.PathEscape(slug), map[string]string{"Accept": "application/json"}, nil)
	if err != nil {
		return ev, err
	}
	if status == http.StatusNotFound {
		return ev, fmt.Errorf("%w: slug %q not found", errEventGone, slug)
	}
	if status != http.StatusOK {
		return ev, fmt.Errorf("dion: event lookup status %d", status)
	}
	if err := json.Unmarshal(body, &ev); err != nil {
		return ev, err
	}
	if ev.ID == "" {
		return ev, fmt.Errorf("dion: event has no id")
	}
	return ev, nil
}

func registerGuest(client *http.Client, gateway, name, eventID string) error {
	body, err := json.Marshal(map[string]string{"name": name, "event_id": eventID})
	if err != nil {
		return err
	}
	status, _, err := httpJSON(client, http.MethodPost, gateway+"/platform/v2/users/register/guest", map[string]string{"Content-Type": "application/json", "Accept": "application/json"}, body)
	if err != nil {
		return err
	}
	if status != http.StatusOK && status != http.StatusCreated {
		return fmt.Errorf("dion: guest register status %d", status)
	}
	return nil
}

func whoami(client *http.Client, gateway string) string {
	status, body, err := httpJSON(client, http.MethodGet, gateway+"/platform/v1/whoami", map[string]string{"Accept": "application/json"}, nil)
	if err != nil || status != http.StatusOK {
		return ""
	}
	var who struct {
		ID      string `json:"id"`
		Profile struct {
			ID string `json:"id"`
		} `json:"profile"`
	}
	if err := json.Unmarshal(body, &who); err != nil {
		return ""
	}
	if who.Profile.ID != "" {
		return who.Profile.ID
	}
	return who.ID
}

func newCryptoSession(client *http.Client, chats string) (string, cipher.AEAD, error) {
	priv, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		return "", nil, err
	}
	reqBody, err := json.Marshal(map[string]interface{}{
		"client_public_key": base64.StdEncoding.EncodeToString(priv.PublicKey().Bytes()),
		"format":            2,
	})
	if err != nil {
		return "", nil, err
	}
	status, body, err := httpJSON(client, http.MethodPost, chats+"/v1/crypto/sessions", map[string]string{"Content-Type": "application/json", "Dc-Encode-Codec-Type": "b64"}, reqBody)
	if err != nil {
		return "", nil, err
	}
	if status == http.StatusUnauthorized {
		return "", nil, errAuthGone
	}
	if status != http.StatusOK && status != http.StatusCreated {
		return "", nil, fmt.Errorf("dion: crypto session status %d", status)
	}
	var hs struct {
		SessionID       string `json:"session_id"`
		ServerPublicKey string `json:"server_public_key"`
		Format          int    `json:"format"`
	}
	if err := json.Unmarshal(body, &hs); err != nil {
		return "", nil, err
	}
	if hs.SessionID == "" || hs.ServerPublicKey == "" {
		return "", nil, fmt.Errorf("dion: incomplete crypto handshake")
	}
	raw, err := base64.StdEncoding.DecodeString(hs.ServerPublicKey)
	if err != nil {
		return "", nil, err
	}
	serverPub, err := ecdh.P256().NewPublicKey(raw)
	if err != nil {
		return "", nil, err
	}
	shared, err := priv.ECDH(serverPub)
	if err != nil {
		return "", nil, err
	}
	key, err := hkdf.Key(sha256.New, shared, nil, "", 32)
	if err != nil {
		return "", nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return "", nil, err
	}
	return hs.SessionID, aead, nil
}

func joinConference(client *http.Client, h hosts, s *session) (*websocket.Conn, string, error) {
	sessionID := makeUUID()
	reqBody, err := json.Marshal(map[string]string{"session_id": sessionID})
	if err != nil {
		return nil, "", err
	}
	status, body, err := httpJSON(client, http.MethodPost, h.gateway+"/conference/v2/connect/wss", map[string]string{"Content-Type": "application/json", "Accept": "application/json"}, reqBody)
	if err != nil {
		return nil, "", err
	}
	if status == http.StatusUnauthorized {
		return nil, "", errAuthGone
	}
	if status != http.StatusOK {
		return nil, "", fmt.Errorf("dion: connect/wss status %d", status)
	}
	var ticket struct {
		SessionID string `json:"session_id"`
		Ticket    string `json:"ticket"`
	}
	if err := json.Unmarshal(body, &ticket); err != nil {
		return nil, "", err
	}
	if ticket.Ticket == "" {
		return nil, "", fmt.Errorf("dion: connect/wss returned no ticket")
	}
	if ticket.SessionID != "" {
		sessionID = ticket.SessionID
	}

	wsURL := h.socket + "?ticket=" + url.QueryEscape(ticket.Ticket) + "&session_id=" + url.QueryEscape(sessionID) + "&socket_version=2.0"
	header := http.Header{}
	header.Set("User-Agent", dionUA)
	header.Set("Origin", dionOrigin)
	header.Set("Accept-Language", "ru")
	dialer := websocket.Dialer{HandshakeTimeout: dionDialTimeout, NetDialContext: transport.DialContext}
	conf, _, err := dialer.Dial(wsURL, header)
	if err != nil {
		return nil, "", fmt.Errorf("dion: conference dial: %w", err)
	}

	chatID, ice, err := conferenceHandshake(conf, sessionID, s.eventID)
	if err != nil {
		conf.Close()
		return nil, "", err
	}
	s.ice = ice
	return conf, chatID, nil
}

func conferenceHandshake(conf *websocket.Conn, sessionID, eventID string) (string, []webrtc.ICEServer, error) {
	deadline := time.Now().Add(dionDialTimeout)
	var ice []webrtc.ICEServer
	send := func(method string, params interface{}) error {
		msg, err := json.Marshal(map[string]interface{}{"jsonrpc": "2.0", "method": method, "params": params})
		if err != nil {
			return err
		}
		conf.SetWriteDeadline(time.Now().Add(dionWriteTimeout))
		return conf.WriteMessage(websocket.TextMessage, msg)
	}
	subscribed := false
	for time.Now().Before(deadline) {
		conf.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, raw, err := conf.ReadMessage()
		if err != nil {
			return "", nil, fmt.Errorf("dion: conference read: %w", err)
		}
		var m struct {
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(raw, &m); err != nil {
			continue
		}
		switch m.Method {
		case "server:you_joined":
			ice = parseIceServers(m.Params)
		case "server:notify:main:connected":
			err := send("client:main:request:subscribe:conference", map[string]interface{}{
				"event_id":                eventID,
				"conf_user_session_id":    sessionID,
				"main_user_session_id":    nil,
				"product_version":         dionProduct,
				"subscription_version":    "2.0",
				"is_ignore_screensharing": false,
			})
			if err != nil {
				return "", nil, err
			}
		case "server:main:response:subscribe:conference":
			subscribed = true
			if err := send("client:request:chat:add_me_to_chat", map[string]interface{}{}); err != nil {
				return "", nil, err
			}
		case "server:chat:you_added_to_chat":
			var p struct {
				ConversationID string `json:"conversation_id"`
			}
			if err := json.Unmarshal(m.Params, &p); err != nil {
				return "", nil, err
			}
			if p.ConversationID == "" {
				return "", nil, fmt.Errorf("dion: added to chat without conversation id")
			}
			if !subscribed {
				utils.Debugf("[DION] chat joined before subscribe response")
			}
			conf.SetReadDeadline(time.Time{})
			return p.ConversationID, ice, nil
		case "server:response:join_error", "server:you_kicked":
			return "", nil, fmt.Errorf("%w: %s", errEventGone, m.Method)
		}
	}
	return "", nil, fmt.Errorf("dion: conference handshake timed out")
}

func openChats(client *http.Client, chatsHost, cryptoID string, aead cipher.AEAD) (*websocket.Conn, error) {
	status, body, err := httpJSON(client, http.MethodGet, chatsHost+"/v2/connect/wss", map[string]string{"Dc-Crypto-Session-Id": cryptoID, "Accept": "application/json"}, nil)
	if err != nil {
		return nil, err
	}
	if status == http.StatusUnauthorized {
		return nil, errAuthGone
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("dion: chats connect/wss status %d", status)
	}
	var cw struct {
		URL      string `json:"url"`
		Protocol int    `json:"protocol"`
	}
	if err := json.Unmarshal(body, &cw); err != nil {
		plain, derr := decryptField(aead, string(body))
		if derr != nil {
			return nil, err
		}
		if err := json.Unmarshal(plain, &cw); err != nil {
			return nil, err
		}
	}
	if cw.URL == "" {
		return nil, fmt.Errorf("dion: chats socket url is empty")
	}
	transport.RegisterCarrierHost("dion", hostOf(cw.URL))
	dialer := websocket.Dialer{HandshakeTimeout: dionDialTimeout, NetDialContext: transport.DialContext}
	conn, _, err := dialer.Dial(cw.URL, http.Header{"User-Agent": []string{dionUA}, "Origin": []string{dionOrigin}, "Accept-Language": []string{"ru"}})
	if err != nil {
		return nil, fmt.Errorf("dion: chats dial: %w", err)
	}
	return conn, nil
}

func (t *Transport) serve(s *session, attempt int) error {
	errCh := make(chan error, 2)
	utils.SafeGo("dion.conference.read", func() { errCh <- t.readConference(s) })
	utils.SafeGo("dion.chats.read", func() { errCh <- t.readChats(s) })
	utils.SafeGo("dion.conference.ping", func() { t.pingLoop(s) })
	restarts := 0
	for {
		link, ready, err := t.openLink(s)
		if err != nil {
			return err
		}
		s.setLink(link)
		go link.retryLoop()
		waiting := true
	inner:
		for {
			var readyCh chan struct{}
			if waiting {
				readyCh = ready
			}
			select {
			case <-t.done:
				return nil
			case <-link.stop:
				restarts++
				if restarts > maxLinkRestarts {
					return errors.New("dion: data channel closed")
				}
				utils.Debugf("[DION] data channel lost, restarting link (%d/%d)", restarts, maxLinkRestarts)
				break inner
			case <-readyCh:
				waiting = false
				t.SetConnected(true)
				t.RecordReconnect()
				t.EmitEvent(transport.EventConnected, strconv.Itoa(attempt+1))
			case err := <-errCh:
				return err
			}
		}
	}
}

const maxLinkRestarts = 3

func (t *Transport) startDCLink(s *session) error {
	link, ready, err := t.openLink(s)
	if err != nil {
		return err
	}
	s.ready = ready
	s.setLink(link)
	return nil
}

func (t *Transport) openLink(s *session) (*dcLink, chan struct{}, error) {
	ready := make(chan struct{})
	var once sync.Once
	tag := s.tag
	if tag == "" {
		tag = randHex(16)
	}
	gen := 0
	s.linkMu.Lock()
	s.linkSeq++
	gen = s.linkSeq
	s.linkMu.Unlock()
	link, err := newDCLinkWithOptions(dcLinkOptions{ice: s.ice, lane: t.opts.Lane}, tag, t.isExit, func(text string) {
		if t.session.Load() != s {
			return
		}
		if err := t.sendChatText(s, text); err != nil {
			utils.Debugf("[DION] signaling send failed: %v", err)
		}
	}, func(p []byte) {
		if t.session.Load() == s {
			t.emit(p)
		}
	}, func() { once.Do(func() { close(ready) }) }, nil)
	if err != nil {
		return nil, nil, err
	}
	link.gen = gen
	link.offerSeq = gen * 1000000
	return link, ready, nil
}

func (t *Transport) pingLoop(s *session) {
	ticker := time.NewTicker(dionPingInterval)
	defer ticker.Stop()
	ping := []byte(`{"jsonrpc":"2.0","method":"client:request:im_here_confirm","params":{}}`)
	for {
		select {
		case <-t.done:
			return
		case <-ticker.C:
			s.writeMu.Lock()
			s.conference.SetWriteDeadline(time.Now().Add(dionWriteTimeout))
			err := s.conference.WriteMessage(websocket.TextMessage, ping)
			s.writeMu.Unlock()
			if err != nil {
				s.conference.Close()
				return
			}
		}
	}
}

func (t *Transport) readConference(s *session) error {
	for {
		s.conference.SetReadDeadline(time.Now().Add(dionReadDeadline))
		_, raw, err := s.conference.ReadMessage()
		if err != nil {
			return fmt.Errorf("dion: conference read: %w", err)
		}
		t.handleSocketFrame(s, raw)
	}
}

func (t *Transport) readChats(s *session) error {
	for {
		s.chats.SetReadDeadline(time.Now().Add(dionReadDeadline))
		_, raw, err := s.chats.ReadMessage()
		if err != nil {
			return fmt.Errorf("dion: chats read: %w", err)
		}
		t.handleSocketFrame(s, raw)
	}
}

func (t *Transport) handleSocketFrame(s *session, raw []byte) {
	var env struct {
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		plain, derr := decryptField(s.aead, string(raw))
		if derr != nil || json.Unmarshal(plain, &env) != nil {
			return
		}
	}
	switch env.Method {
	case "server:notify:chats:message_new":
		t.handleChatsMessage(s, env.Params)
	}
}

func (t *Transport) handleChatsMessage(s *session, params json.RawMessage) {
	var p struct {
		Message struct {
			Creator struct {
				UserID string `json:"user_id"`
			} `json:"creator"`
			FormattedContent struct {
				Elements []struct {
					Text string `json:"text"`
				} `json:"elements"`
			} `json:"formatted_content"`
		} `json:"message"`
	}
	if err := json.Unmarshal(params, &p); err != nil {
		return
	}
	if s.userID != "" && p.Message.Creator.UserID == s.userID {
		return
	}
	for _, el := range p.Message.FormattedContent.Elements {
		t.consumeText(s, el.Text)
	}
}

func (t *Transport) consumeText(s *session, field string) {
	if field == "" {
		return
	}
	text := field
	if plain, err := decryptField(s.aead, field); err == nil {
		text = string(plain)
	}
	if sig, ok := decodeDCSignal(text); ok {
		if t.session.Load() == s {
			if link := s.currentLink(); link != nil {
				link.handleSignal(sig)
			}
		}
	}
}

func (t *Transport) sendChatText(s *session, text string) error {
	msg, err := s.encryptTextElement(text)
	if err != nil {
		return err
	}
	return t.postMessages(s, []map[string]interface{}{msg})
}

func (s *session) encryptTextElement(text string) (map[string]interface{}, error) {
	enc, err := encryptField(s.aead, []byte(text))
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{
		"attachments_ids": []string{},
		"formatted_content": map[string]interface{}{
			"elements": []map[string]interface{}{{
				"style": map[string]bool{"bold": false, "italic": false, "strike": false, "underline": false},
				"text":  enc,
				"type":  "text",
			}},
			"type": "rich_text",
		},
		"intermediate_id": makeUUID(),
	}, nil
}

func (t *Transport) postMessages(s *session, msgs []map[string]interface{}) error {
	body, err := json.Marshal(map[string]interface{}{"conversation_id": s.chatID, "messages": msgs})
	if err != nil {
		return err
	}
	headers := map[string]string{
		"Content-Type":              "application/json",
		"Dc-Crypto-Session-Id":      s.cryptoID,
		"Dc-Encode-Codec-Type":      "b64",
		"Dc-Encoded-Data-Over-Json": "true",
		"Dc-Encrypted-Paths":        "messages.#.formatted_content.elements.#.command,messages.#.formatted_content.elements.#.text,messages.#.formatted_content.elements.#.url",
	}
	waitSendSlot()
	status, respBody, err := httpJSON(s.client, http.MethodPost, s.hosts.chats+"/v1/messages/batch", headers, body)
	if err != nil {
		return err
	}
	if status == http.StatusUnauthorized {
		return errAuthGone
	}
	if status != http.StatusOK {
		return fmt.Errorf("dion: message batch status %d: %s", status, shortStr(string(respBody), 120))
	}
	return nil
}

var lastSend atomic.Int64

func waitSendSlot() {
	if dionMinInterval <= 0 {
		return
	}
	next := lastSend.Load() + int64(dionMinInterval)
	now := time.Now().UnixNano()
	if next > now {
		time.Sleep(time.Duration(next - now))
	}
	lastSend.Store(time.Now().UnixNano())
}

func encryptField(aead cipher.AEAD, plain []byte) (string, error) {
	iv := make([]byte, aead.NonceSize())
	if _, err := rand.Read(iv); err != nil {
		return "", err
	}
	ct := aead.Seal(nil, iv, plain, nil)
	return base64.StdEncoding.EncodeToString(iv) + base64.StdEncoding.EncodeToString(ct), nil
}

func decryptField(aead cipher.AEAD, field string) ([]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(field)
	if err != nil {
		return nil, err
	}
	if len(raw) <= aead.NonceSize() {
		return nil, fmt.Errorf("dion: short encrypted field")
	}
	return aead.Open(nil, raw[:aead.NonceSize()], raw[aead.NonceSize():], nil)
}

func httpJSON(client *http.Client, method, target string, headers map[string]string, body []byte) (int, []byte, error) {
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, target, rdr)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("User-Agent", dionUA)
	req.Header.Set("Accept-Language", "ru")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, data, nil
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

var (
	regexpSlugURL = regexp.MustCompile(`/event/([A-Za-z0-9_-]+)`)
	regexpSlug    = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
)

func extractSlug(raw string) string {
	if m := regexpSlugURL.FindStringSubmatch(raw); m != nil {
		return m[1]
	}
	if u, err := url.Parse(raw); err == nil {
		if v := u.Query().Get("slug"); v != "" {
			return v
		}
	}
	if raw != "" && regexpSlug.MatchString(raw) {
		return raw
	}
	return ""
}

func makeUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		binary.BigEndian.PutUint64(b[:8], uint64(time.Now().UnixNano()))
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func randHex(n int) string {
	b := make([]byte, (n+1)/2)
	if _, err := rand.Read(b); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(b)[:n]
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
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			return time.Duration(n) * time.Millisecond
		}
	}
	return time.Duration(def) * time.Millisecond
}

func shortStr(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
