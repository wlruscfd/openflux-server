package dion

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/script"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

type moduleExit struct {
	tag          string
	recv         chan []byte
	dropIncoming bool
	mu           sync.Mutex
	link         *dcLink
	gen          int
	stopped      bool
}

func (e *moduleExit) current() *dcLink {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.link
}

func (e *moduleExit) peer() string {
	l := e.current()
	if l == nil {
		return ""
	}
	return linkedPeer(l)
}

func (e *moduleExit) stop() {
	e.mu.Lock()
	e.stopped = true
	l := e.link
	e.mu.Unlock()
	if l != nil {
		l.close()
	}
}

func (e *moduleExit) isStopped() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.stopped
}

type moduleStand struct {
	t         *testing.T
	srv       *httptest.Server
	js        *script.ScriptTransport
	incoming  chan dcSignal
	outgoing  chan string
	received  chan []byte
	exitsMu   sync.Mutex
	exits     []*moduleExit
	stop      chan struct{}
	boxMu     sync.Mutex
	box       cipher.AEAD
	ready     chan struct{}
	readyOnce sync.Once
}

func newModuleStand(t *testing.T, in string, loadICE bool) *moduleStand {
	t.Helper()
	utils.EnableDebug()
	s := &moduleStand{
		t:        t,
		incoming: make(chan dcSignal, 512),
		outgoing: make(chan string, 512),
		received: make(chan []byte, 64),
		stop:     make(chan struct{}),
		ready:    make(chan struct{}),
	}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	mux := http.NewServeMux()
	s.srv = httptest.NewServer(mux)
	ws := "ws" + strings.TrimPrefix(s.srv.URL, "http")

	mux.HandleFunc("/env", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "{}") })
	mux.HandleFunc("/conference/v2/events/slug/test", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"id":"test","status":"active"}`)
	})
	mux.HandleFunc("/platform/v2/users/register/guest", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "{}") })
	mux.HandleFunc("/platform/v1/whoami", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"id":"js"}`) })
	mux.HandleFunc("/conference/v2/connect/wss", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"ticket":"test"}`) })
	mux.HandleFunc("/v1/crypto/sessions", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Key []byte `json:"client_public_key"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		remote, err := ecdh.P256().NewPublicKey(req.Key)
		if err != nil {
			t.Error(err)
			return
		}
		priv, err := ecdh.P256().GenerateKey(rand.Reader)
		if err != nil {
			t.Error(err)
			return
		}
		secret, err := priv.ECDH(remote)
		if err != nil {
			t.Error(err)
			return
		}
		key, err := hkdf.Key(sha256.New, secret, nil, "", 32)
		if err != nil {
			t.Error(err)
			return
		}
		block, _ := aes.NewCipher(key)
		box, _ := cipher.NewGCM(block)
		s.boxMu.Lock()
		s.box = box
		s.boxMu.Unlock()
		s.readyOnce.Do(func() { close(s.ready) })
		json.NewEncoder(w).Encode(map[string]any{"session_id": "test", "server_public_key": priv.PublicKey().Bytes()})
	})
	mux.HandleFunc("/conf", func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		send := func(method string, params any) {
			msg := map[string]any{"method": method}
			if params != nil {
				msg["params"] = params
			}
			c.WriteJSON(msg)
		}
		send("server:notify:main:connected", nil)
		if _, _, err = c.ReadMessage(); err != nil {
			return
		}
		if loadICE {
			send("server:you_joined", map[string]any{"ice_servers": []map[string]any{{
				"urls":       []string{"turn:127.0.0.1:1?transport=tcp"},
				"username":   "ofx",
				"credential": "ofx",
			}}})
		} else {
			send("server:you_joined", nil)
		}
		send("server:main:response:subscribe:conference", nil)
		if _, _, err = c.ReadMessage(); err != nil {
			return
		}
		send("server:chat:you_added_to_chat", map[string]any{"conversation_id": "room"})
		<-s.stop
	})
	mux.HandleFunc("/v2/connect/wss", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{"url": ws + "/chat"})
	})
	mux.HandleFunc("/chat", func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		<-s.ready
		for {
			select {
			case <-s.stop:
				return
			case sig := <-s.outgoing:
				s.boxMu.Lock()
				box := s.box
				s.boxMu.Unlock()
				field, err := encryptField(box, []byte(sig))
				if err != nil {
					t.Error(err)
					return
				}
				if err := c.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`{"method":"server:notify:chats:message_new","params":{"message":{"formatted_content":{"elements":[{"text":%q}]}}}}`, field))); err != nil {
					return
				}
			}
		}
	})
	mux.HandleFunc("/v1/messages/batch", func(w http.ResponseWriter, r *http.Request) {
		<-s.ready
		var req struct {
			Messages []struct {
				Content struct{ Elements []struct{ Text string } } `json:"formatted_content"`
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		s.boxMu.Lock()
		box := s.box
		s.boxMu.Unlock()
		for _, m := range req.Messages {
			for _, e := range m.Content.Elements {
				plain, err := decryptField(box, e.Text)
				if err != nil {
					t.Error(err)
					return
				}
				sig, ok := decodeDCSignal(string(plain))
				if !ok {
					t.Error("non-signaling chat data")
					return
				}
				select {
				case s.incoming <- sig:
				default:
					t.Error("incoming signal queue full")
				}
			}
		}
		fmt.Fprint(w, "{}")
	})

	go s.dispatch()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pkg := filepath.Join(t.TempDir(), "dion.flux")
	local := fmt.Sprintf("\nDION_DEFAULTS.gateway=%q; DION_DEFAULTS.chats=%q; DION_DEFAULTS.envs=%q; DION_DEFAULTS.socket=%q;", s.srv.URL, s.srv.URL, s.srv.URL+"/env", ws+"/conf")
	if err := script.WritePackage(pkg, script.PackageManifest{ID: "dion", Name: "DION", Version: "1.0.0", Wire: 2, API: 2}, append(bytes.Clone([]byte(in)), local...), nil, priv, true); err != nil {
		t.Fatal(err)
	}
	js, err := script.New("dion", pkg, pub, "test", map[string]any{}, transport.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	js.Receive(func(p []byte) { s.received <- bytes.Clone(p) })
	s.js = js
	return s
}

func (s *moduleStand) dispatch() {
	for {
		select {
		case <-s.stop:
			return
		case sig := <-s.incoming:
			s.exitsMu.Lock()
			exits := append([]*moduleExit(nil), s.exits...)
			s.exitsMu.Unlock()
			for _, e := range exits {
				if e.dropIncoming {
					continue
				}
				if l := e.current(); l != nil {
					l.handleSignal(sig)
				}
			}
		}
	}
}

func (s *moduleStand) addExit(tag string, dropIncoming bool) *moduleExit {
	s.t.Helper()
	e := &moduleExit{tag: tag, recv: make(chan []byte, 64), dropIncoming: dropIncoming}
	s.exitsMu.Lock()
	s.exits = append(s.exits, e)
	s.exitsMu.Unlock()
	go s.runExit(e)
	return e
}

func (s *moduleStand) runExit(e *moduleExit) {
	restarts := 0
	for {
		e.mu.Lock()
		if e.stopped {
			e.mu.Unlock()
			return
		}
		e.gen++
		gen := e.gen
		e.mu.Unlock()
		link, err := newDCLink(nil, e.tag, true, func(text string) {
			select {
			case s.outgoing <- text:
			case <-s.stop:
			}
		}, func(p []byte) {
			select {
			case e.recv <- bytes.Clone(p):
			default:
			}
		}, nil, nil)
		if err != nil {
			s.t.Errorf("exit link: %v", err)
			return
		}
		link.gen = gen
		link.offerSeq = gen * 1000000
		e.mu.Lock()
		e.link = link
		e.mu.Unlock()
		go link.retryLoop()
		select {
		case <-s.stop:
			link.close()
			return
		case <-link.stop:
		}
		if e.isStopped() {
			return
		}
		restarts++
		if restarts > maxLinkRestarts {
			return
		}
	}
}

func (s *moduleStand) close() {
	close(s.stop)
	s.exitsMu.Lock()
	exits := append([]*moduleExit(nil), s.exits...)
	s.exitsMu.Unlock()
	for _, e := range exits {
		e.stop()
	}
	if s.js != nil {
		s.js.Stop()
	}
	s.srv.Close()
}

func waitModuleConnected(t *testing.T, s *moduleStand, limit time.Duration) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if s.js.IsConnected() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	state, msg := s.js.LastState()
	t.Fatalf("JS module did not connect: state=%s msg=%s", state, msg)
}

func waitChannel(t *testing.T, s *moduleStand, e *moduleExit, limit time.Duration) *dcLink {
	t.Helper()
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		l := e.current()
		if l != nil && l.isOpen() && s.js.IsConnected() && e.peer() != "" {
			return l
		}
		time.Sleep(50 * time.Millisecond)
	}
	state, msg := s.js.LastState()
	t.Fatalf("JS module and exit %s did not open a channel: state=%s msg=%s", e.tag, state, msg)
	return nil
}

func moduleRoundTrip(t *testing.T, s *moduleStand, e *moduleExit, label string) {
	t.Helper()
	toExit := []byte("module-to-exit-" + label)
	if err := s.js.Send(toExit); err != nil {
		t.Fatalf("%s send to exit: %v", label, err)
	}
	select {
	case got := <-e.recv:
		if !bytes.Equal(got, toExit) {
			t.Fatalf("%s exit payload mismatch", label)
		}
	case <-time.After(8 * time.Second):
		t.Fatalf("%s exit did not receive payload", label)
	}
	script := e.current()
	if script == nil {
		t.Fatalf("%s exit link missing", label)
	}
	toJS := []byte("module-to-js-" + label)
	if err := script.send(toJS); err != nil {
		t.Fatalf("%s exit send: %v", label, err)
	}
	select {
	case got := <-s.received:
		if !bytes.Equal(got, toJS) {
			t.Fatalf("%s JS payload mismatch", label)
		}
	case <-time.After(8 * time.Second):
		t.Fatalf("%s JS did not receive payload", label)
	}
}

func moduleSource(t *testing.T) string {
	t.Helper()
	source := os.Getenv("OPENFLUX_TEST_DION_JS")
	if source == "" {
		t.Skip("set OPENFLUX_TEST_DION_JS to the module source")
	}
	src, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	return string(src)
}

func linkedPeer(l *dcLink) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.peerTag
}

func TestModulePinnedExitSurvivesRelayTimeout(t *testing.T) {
	src := moduleSource(t)
	s := newModuleStand(t, src, true)
	defer s.close()
	good := s.addExit("exit-a-00000001", false)
	if err := s.js.Start(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 8*time.Second, "selected exit accepted answer", func() bool {
		return good.peer() != ""
	})
	poison := s.addExit("exit-b-00000002", true)
	waitChannel(t, s, good, 25*time.Second)
	if l := poison.current(); l != nil && l.isOpen() {
		t.Fatal("poison exit opened a channel")
	}
	moduleRoundTrip(t, s, good, "after-relay-timeout")
}

func TestModuleSingleExitRepeatedOffersAndLinkRestart(t *testing.T) {
	src := moduleSource(t)
	s := newModuleStand(t, src, true)
	defer s.close()
	exit := s.addExit("exit-a-00000001", false)
	if err := s.js.Start(); err != nil {
		t.Fatal(err)
	}
	waitChannel(t, s, exit, 25*time.Second)
	moduleRoundTrip(t, s, exit, "initial")

	old := exit.current()
	old.close()
	waitFor(t, 10*time.Second, "exit link restart", func() bool {
		l := exit.current()
		return l != nil && l != old
	})
	waitChannel(t, s, exit, 25*time.Second)
	moduleRoundTrip(t, s, exit, "after-link-restart")
}

func TestModuleSwitchesExitAfterSelectedStops(t *testing.T) {
	src := moduleSource(t)
	s := newModuleStand(t, src, false)
	defer s.close()
	first := s.addExit("exit-a-00000001", false)
	if err := s.js.Start(); err != nil {
		t.Fatal(err)
	}
	waitChannel(t, s, first, 20*time.Second)
	moduleRoundTrip(t, s, first, "first")
	second := s.addExit("exit-b-00000002", false)
	time.Sleep(1500 * time.Millisecond)
	if second.current().isOpen() {
		t.Fatal("second exit stole a connected client")
	}
	first.stop()
	waitChannel(t, s, second, 25*time.Second)
	moduleRoundTrip(t, s, second, "after-switch")
}
