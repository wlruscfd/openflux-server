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
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/script"
)

func TestDionModuleInterop(t *testing.T) {
	source := os.Getenv("OPENFLUX_TEST_DION_JS")
	if source == "" {
		t.Skip("set OPENFLUX_TEST_DION_JS to the module source")
	}
	src, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	for _, exit := range []bool{false, true} {
		t.Run(fmt.Sprintf("jsExit=%t", exit), func(t *testing.T) { testModulePeer(t, src, exit) })
	}
}

func testModulePeer(t *testing.T, src []byte, exit bool) {
	incoming := make(chan dcSignal, 8)
	outgoing := make(chan string, 8)
	packets := make(chan []byte, 8)
	received := make(chan []byte, 8)
	peer, err := newDCLink(nil, "native", !exit, func(s string) { outgoing <- s }, func(b []byte) { packets <- bytes.Clone(b) }, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.close()
	var box cipher.AEAD
	ready := make(chan struct{})
	done := make(chan struct{})
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	defer srv.Close()
	defer close(done)
	ws := "ws" + strings.TrimPrefix(srv.URL, "http")
	mux.HandleFunc("/env", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "{}") })
	mux.HandleFunc("/conference/v2/events/slug/test", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"id":"test","status":"active"}`) })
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
		box, _ = cipher.NewGCM(block)
		close(ready)
		json.NewEncoder(w).Encode(map[string]any{"session_id": "test", "server_public_key": priv.PublicKey().Bytes()})
	})
	mux.HandleFunc("/conf", func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		send := func(method string) {
			c.WriteJSON(map[string]any{"method": method, "params": map[string]any{"conversation_id": "room"}})
		}
		send("server:notify:main:connected")
		if _, _, err = c.ReadMessage(); err != nil {
			return
		}
		send("server:you_joined")
		send("server:main:response:subscribe:conference")
		if _, _, err = c.ReadMessage(); err != nil {
			return
		}
		send("server:chat:you_added_to_chat")
		<-done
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
		<-ready
		for {
			select {
			case <-done:
				return
			case sig := <-outgoing:
				field, err := encryptField(box, []byte(sig))
				if err != nil {
					t.Error(err)
					return
				}
				c.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`{"method":"server:notify:chats:message_new","params":{"message":{"formatted_content":{"elements":[{"text":%q}]}}}}`, field)))
			}
		}
	})
	mux.HandleFunc("/v1/messages/batch", func(w http.ResponseWriter, r *http.Request) {
		<-ready
		var req struct {
			Messages []struct {
				Content struct{ Elements []struct{ Text string } } `json:"formatted_content"`
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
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
				incoming <- sig
			}
		}
		fmt.Fprint(w, "{}")
	})
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pkg := filepath.Join(t.TempDir(), "dion.flux")
	local := fmt.Sprintf("\nDION_DEFAULTS.gateway=%q; DION_DEFAULTS.chats=%q; DION_DEFAULTS.envs=%q; DION_DEFAULTS.socket=%q;", srv.URL, srv.URL, srv.URL+"/env", ws+"/conf")
	if err := script.WritePackage(pkg, script.PackageManifest{ID: "dion", Name: "DION", Version: "1.0.0", Wire: 2, API: 2}, append(bytes.Clone(src), local...), nil, priv, true); err != nil {
		t.Fatal(err)
	}
	tr, err := script.New("dion", pkg, pub, "test", map[string]any{"exit": exit}, transport.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	tr.Receive(func(p []byte) { received <- bytes.Clone(p) })
	if err = tr.Start(); err != nil {
		t.Fatal(err)
	}
	defer tr.Stop()
	if !exit {
		if err := peer.offer(); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.After(15 * time.Second)
	for !tr.IsConnected() || !peer.isOpen() {
		select {
		case sig := <-incoming:
			peer.handleSignal(sig)
		case <-time.After(20 * time.Millisecond):
		case <-deadline:
			state, msg := tr.LastState()
			t.Fatalf("timeout %s %s", state, msg)
		}
	}
	payload := bytes.Repeat([]byte{0, 255, 37, 42}, 2048)
	if err = tr.Send(payload); err != nil {
		t.Fatal(err)
	}
	if err = peer.send(payload); err != nil {
		t.Fatal(err)
	}
	for _, ch := range []chan []byte{packets, received} {
		select {
		case data := <-ch:
			if !bytes.Equal(data, payload) {
				t.Fatal("payload mismatch")
			}
		case <-deadline:
			t.Fatal("packet missing")
		}
	}
}
