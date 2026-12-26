package dion

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"
)

type mockDionCrypto struct {
	uid  string
	aead cipher.AEAD
}

type mockDionChat struct {
	conn *websocket.Conn
	mu   sync.Mutex
	sid  string
	uid  string
	aead cipher.AEAD
}

func (c *mockDionChat) writeJSON(v interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	_ = c.conn.WriteJSON(v)
}

type mockDion struct {
	t        *testing.T
	srv      *httptest.Server
	upgrader websocket.Upgrader
	mu       sync.Mutex
	nextUID  int
	cryptos  map[string]*mockDionCrypto
	chats    map[string]*mockDionChat
	ice      []webrtc.ICEServer
}

func startMockDion(t *testing.T, ice []webrtc.ICEServer) *mockDion {
	t.Helper()
	m := &mockDion{
		t:        t,
		upgrader: websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }},
		cryptos:  make(map[string]*mockDionCrypto),
		chats:    make(map[string]*mockDionChat),
		ice:      ice,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/platform/envs.json", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(`{}`)) })
	mux.HandleFunc("/conference/v2/events/slug/", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "evt-mock", "slug": "mock", "status": "active"})
	})
	mux.HandleFunc("/platform/v2/users/register/guest", m.handleRegisterGuest)
	mux.HandleFunc("/platform/v1/whoami", m.handleWhoami)
	mux.HandleFunc("/v1/crypto/sessions", m.handleCrypto)
	mux.HandleFunc("/conference/v2/connect/wss", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"ticket": "mock", "session_id": "sess"})
	})
	mux.HandleFunc("/conf", m.handleConf)
	mux.HandleFunc("/v2/connect/wss", m.handleChatsURL)
	mux.HandleFunc("/chat", m.handleChat)
	mux.HandleFunc("/v1/messages/batch", m.handleBatch)
	m.srv = httptest.NewServer(mux)
	t.Cleanup(m.srv.Close)
	return m
}

func (m *mockDion) override(slug string) (string, *HostOverride) {
	wsURL := "ws" + strings.TrimPrefix(m.srv.URL, "http")
	return "https://dion.vc/event/" + slug, &HostOverride{
		Gateway: m.srv.URL,
		Socket:  wsURL + "/conf",
		Chats:   m.srv.URL,
	}
}

func (m *mockDion) handleRegisterGuest(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name    string `json:"name"`
		EventID string `json:"event_id"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	m.nextUID++
	uid := fmt.Sprintf("guest-%d", m.nextUID)
	m.mu.Unlock()
	http.SetCookie(w, &http.Cookie{Name: "mock_uid", Value: uid, Path: "/"})
	_, _ = w.Write([]byte(`{"ok":true}`))
}

func (m *mockDion) uidFromRequest(r *http.Request) string {
	c, err := r.Cookie("mock_uid")
	if err != nil {
		return ""
	}
	return c.Value
}

func (m *mockDion) handleWhoami(w http.ResponseWriter, r *http.Request) {
	_ = json.NewEncoder(w).Encode(map[string]any{"id": m.uidFromRequest(r)})
}

func (m *mockDion) handleCrypto(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ClientPublicKey string `json:"client_public_key"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	raw, err := base64.StdEncoding.DecodeString(req.ClientPublicKey)
	if err != nil {
		http.Error(w, "bad key", http.StatusBadRequest)
		return
	}
	clientPub, err := ecdh.P256().NewPublicKey(raw)
	if err != nil {
		http.Error(w, "bad key", http.StatusBadRequest)
		return
	}
	priv, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		http.Error(w, "keygen", http.StatusInternalServerError)
		return
	}
	shared, err := priv.ECDH(clientPub)
	if err != nil {
		http.Error(w, "ecdh", http.StatusInternalServerError)
		return
	}
	key, err := hkdf.Key(sha256.New, shared, nil, "", 32)
	if err != nil {
		http.Error(w, "hkdf", http.StatusInternalServerError)
		return
	}
	block, _ := aes.NewCipher(key)
	aead, _ := cipher.NewGCM(block)
	m.mu.Lock()
	id := randomID("crypto-")
	m.cryptos[id] = &mockDionCrypto{uid: m.uidFromRequest(r), aead: aead}
	m.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]any{
		"session_id":        id,
		"server_public_key": base64.StdEncoding.EncodeToString(priv.PublicKey().Bytes()),
		"format":            2,
	})
}

func (m *mockDion) handleConf(w http.ResponseWriter, r *http.Request) {
	conn, err := m.upgrader.Upgrade(w, r, nil)
	if err != nil {
		m.t.Errorf("conf upgrade: %v", err)
		return
	}
	defer conn.Close()
	write := func(method string, params any) {
		_ = conn.WriteJSON(map[string]any{"method": method, "params": params})
	}
	write("server:notify:main:connected", map[string]any{})
	servers := make([]map[string]any, 0, len(m.ice))
	for _, s := range m.ice {
		servers = append(servers, map[string]any{"urls": s.URLs, "username": s.Username, "credential": s.Credential})
	}
	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var env struct {
			Method string `json:"method"`
		}
		if json.Unmarshal(raw, &env) != nil {
			continue
		}
		switch env.Method {
		case "client:main:request:subscribe:conference":
			write("server:you_joined", map[string]any{"ice_servers": servers})
			write("server:main:response:subscribe:conference", map[string]any{})
		case "client:request:chat:add_me_to_chat":
			write("server:chat:you_added_to_chat", map[string]any{"conversation_id": "conv-mock"})
		}
	}
}

func (m *mockDion) handleChatsURL(w http.ResponseWriter, r *http.Request) {
	sid := r.Header.Get("Dc-Crypto-Session-Id")
	m.mu.Lock()
	c := m.cryptos[sid]
	m.mu.Unlock()
	if c == nil {
		http.Error(w, "unknown crypto", http.StatusUnauthorized)
		return
	}
	wsURL := "ws" + strings.TrimPrefix(m.srv.URL, "http") + "/chat?sid=" + sid
	_ = json.NewEncoder(w).Encode(map[string]any{"url": wsURL, "protocol": 2})
}

func (m *mockDion) handleChat(w http.ResponseWriter, r *http.Request) {
	sid := r.URL.Query().Get("sid")
	m.mu.Lock()
	c := m.cryptos[sid]
	m.mu.Unlock()
	if c == nil {
		http.Error(w, "unknown crypto", http.StatusUnauthorized)
		return
	}
	conn, err := m.upgrader.Upgrade(w, r, nil)
	if err != nil {
		m.t.Errorf("chat upgrade: %v", err)
		return
	}
	chat := &mockDionChat{conn: conn, sid: sid, uid: c.uid, aead: c.aead}
	m.mu.Lock()
	m.chats[sid] = chat
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.chats, sid)
		m.mu.Unlock()
		_ = conn.Close()
	}()
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
	}
}

func (m *mockDion) handleBatch(w http.ResponseWriter, r *http.Request) {
	sid := r.Header.Get("Dc-Crypto-Session-Id")
	m.mu.Lock()
	sender := m.cryptos[sid]
	m.mu.Unlock()
	if sender == nil {
		http.Error(w, "unknown crypto", http.StatusUnauthorized)
		return
	}
	var req struct {
		ConversationID string `json:"conversation_id"`
		Messages       []struct {
			FormattedContent struct {
				Elements []struct {
					Text string `json:"text"`
				} `json:"elements"`
			} `json:"formatted_content"`
		} `json:"messages"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	for _, msg := range req.Messages {
		for _, el := range msg.FormattedContent.Elements {
			plain, err := decryptField(sender.aead, el.Text)
			if err != nil {
				m.t.Errorf("mock dion: batch decrypt failed: %v", err)
				http.Error(w, "decrypt", http.StatusBadRequest)
				return
			}
			m.mu.Lock()
			recipients := make([]*mockDionChat, 0, len(m.chats))
			for _, chat := range m.chats {
				if chat.uid != sender.uid {
					recipients = append(recipients, chat)
				}
			}
			m.mu.Unlock()
			for _, chat := range recipients {
				enc, err := encryptField(chat.aead, plain)
				if err != nil {
					continue
				}
				chat.writeJSON(map[string]any{
					"method": "server:notify:chats:message_new",
					"params": map[string]any{
						"message": map[string]any{
							"creator": map[string]any{"user_id": sender.uid},
							"formatted_content": map[string]any{
								"elements": []map[string]any{{"text": enc, "type": "text"}},
								"type":     "rich_text",
							},
						},
					},
				})
			}
		}
	}
	_, _ = w.Write([]byte(`{}`))
}
