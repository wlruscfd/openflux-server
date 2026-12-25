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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

func TestExtractSlug(t *testing.T) {
	cases := map[string]string{
		"https://dion.vc/event/abc-def-ghi":           "abc-def-ghi",
		"https://dion.vc/event/abc-def-ghi?showWeb=1": "abc-def-ghi",
		"https://dion.vc/auth/login/guest?slug=abc_1": "abc_1",
		"plain-slug":            "plain-slug",
		"https://dion.vc/chats": "",
	}
	for in, want := range cases {
		if got := extractSlug(in); got != want {
			t.Errorf("extractSlug(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNoChatFallback(t *testing.T) {
	tr := NewTransport("https://dion.vc/event/test", transport.DefaultConfig(), false)
	if tr.Send([]byte("test")) == nil {
		t.Fatal("sent before joining")
	}
	s := &session{link: &dcLink{stop: make(chan struct{})}}
	tr.session.Store(s)
	if tr.IsConnected() || tr.Send([]byte("test")) == nil {
		t.Fatal("chat was treated as connected")
	}
	s.link.close()
	if tr.IsConnected() || tr.Send([]byte("test")) == nil {
		t.Fatal("closed channel accepted data")
	}
}

func TestEncryptDecryptField(t *testing.T) {
	aead := testAEAD(t)
	enc, err := encryptField(aead, []byte("hello dion"))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := decryptField(aead, enc)
	if err != nil {
		t.Fatal(err)
	}
	if string(plain) != "hello dion" {
		t.Fatalf("round trip = %q", plain)
	}
	raw, _ := base64.StdEncoding.DecodeString(enc)
	raw[len(raw)-1] ^= 0xff
	if _, err := decryptField(aead, base64.StdEncoding.EncodeToString(raw)); err == nil {
		t.Fatal("tampered field decrypted")
	}
}

func testAEAD(t *testing.T) cipher.AEAD {
	t.Helper()
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		t.Fatal(err)
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	return aead
}

func TestCryptoSessionHandshake(t *testing.T) {
	var serverKey []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/crypto/sessions" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		var req struct {
			ClientPublicKey string `json:"client_public_key"`
			Format          int    `json:"format"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.Format != 2 {
			http.Error(w, "format", http.StatusBadRequest)
			return
		}
		clientRaw, err := base64.StdEncoding.DecodeString(req.ClientPublicKey)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		clientPub, err := ecdh.P256().NewPublicKey(clientRaw)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		priv, err := ecdh.P256().GenerateKey(rand.Reader)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		shared, err := priv.ECDH(clientPub)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		serverKey, err = hkdf.Key(sha256.New, shared, nil, "", 32)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"session_id":        "session-1",
			"server_public_key": base64.StdEncoding.EncodeToString(priv.PublicKey().Bytes()),
			"format":            2,
		})
	}))
	defer srv.Close()

	sessionID, aead, err := newCryptoSession(srv.Client(), srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if sessionID != "session-1" {
		t.Fatalf("session id = %q", sessionID)
	}
	enc, err := encryptField(aead, []byte("tunnel data"))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := base64.StdEncoding.DecodeString(enc)
	block, err := aes.NewCipher(serverKey)
	if err != nil {
		t.Fatal(err)
	}
	serverAEAD, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := serverAEAD.Open(nil, raw[:12], raw[12:], nil)
	if err != nil {
		t.Fatalf("server side could not decrypt: %v", err)
	}
	if string(plain) != "tunnel data" {
		t.Fatalf("server side plaintext = %q", plain)
	}
}
