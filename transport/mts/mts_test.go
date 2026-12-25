package mts

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

const (
	sampleBoardUID  = "11111111-2222-4333-8444-555555555555"
	sampleToken     = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	sampleClientUID = "99999999-8888-4777-8666-555544443333"
)

const samplePage = `<script type="module" defer charset="utf-8">
    const baseInfo = {
        accountId:  0 ,
        accountName: "Guest",
        token: "` + sampleToken + `",
        boardUID: "` + sampleBoardUID + `",
        boardName: "gg",
        access: "view_mini",
        navigationMode: "trackpad",
        fePrefix: "2026-09-21.178998474",
        boardAccessToken: "",
        appDomain: "my.mts-link.ru/boards",
        isSSL:  true ,
        wsDomain: "wss://wsboard.mts-link.ru/boards",
        reserveWsDomain: "wss://wsboard2.mts-link.ru/boards",
        needPassword:  false ,
        temporary:  true ,
        clientUID: "` + sampleClientUID + `",
        signature: "eyJhbGciOiJIUzI1NiJ9.eyJ0ZW1wb3JhbnkiOnRydWV9.sig",
    };
</script>`

func newTestTransport(sink *[][]byte) *Transport {
	tr := NewTransport("", transport.DefaultConfig())
	tr.Receive(func(b []byte) { *sink = append(*sink, b) })
	return tr
}

func testSession(t *testing.T) *mtsSession {
	t.Helper()
	return &mtsSession{Info: mtsInfo{token: "tok", guestName: "guest_test"}}
}

func TestExtractBoardUID(t *testing.T) {
	cases := map[string]string{
		"https://my.mts-link.ru/boards/board/" + sampleBoardUID:          sampleBoardUID,
		"https://my.mts-link.ru/boards/board/" + sampleBoardUID + "/":    sampleBoardUID,
		"https://my.mts-link.ru/boards/board/" + sampleBoardUID + "?x=1": sampleBoardUID,
		"https://my.mts-link.ru/boards/":                                 "",
		"":                                                               "",
	}
	for in, want := range cases {
		if got := extractBoardUID(in); got != want {
			t.Errorf("extractBoardUID(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestScrapeGuestIdentity(t *testing.T) {
	if got := jsStringField(samplePage, "token"); got != sampleToken {
		t.Errorf("token = %q", got)
	}
	if got := jsStringField(samplePage, "wsDomain"); got != "wss://wsboard.mts-link.ru/boards" {
		t.Errorf("wsDomain = %q", got)
	}
	if got := jsStringField(samplePage, "reserveWsDomain"); got != "wss://wsboard2.mts-link.ru/boards" {
		t.Errorf("reserveWsDomain = %q", got)
	}
	if got := jsStringField(samplePage, "appDomain"); got != "my.mts-link.ru/boards" {
		t.Errorf("appDomain = %q", got)
	}
	if got := jsStringField(samplePage, "boardAccessToken"); got != "" {
		t.Errorf("boardAccessToken = %q, want empty", got)
	}
	if !jsBoolField(samplePage, "temporary") {
		t.Error("temporary should be true")
	}
	if jsBoolField(samplePage, "needPassword") {
		t.Error("needPassword should be false")
	}
	if jsBoolField(samplePage, "missingKey") {
		t.Error("missingKey should be false")
	}
}

func TestHandleViewDeliversForeignPacket(t *testing.T) {
	mine := "11111111-1111-4111-8111-111111111111"
	sess := testSession(t)
	sess.sessionUID.Store(&mine)

	var got [][]byte
	tr := newTestTransport(&got)

	payload := []byte("tunnel-packet-bytes")
	encoded := base64.StdEncoding.EncodeToString(payload)
	msg := `{"type":"fast","subtype":"view","data":{"sessionUID":"22222222-2222-4222-8222-222222222222",` +
		`"cursorPosition":{"x":"` + encoded + `","y":123},"viewPosition":{}}}`
	tr.handleMessage(sess, []byte(msg))

	if len(got) != 1 || string(got[0]) != string(payload) {
		t.Fatalf("expected one payload %q, got %#v", payload, got)
	}
}

func TestHandleViewUnbatchesBatchFrame(t *testing.T) {
	mine := "11111111-1111-4111-8111-111111111111"
	sess := testSession(t)
	sess.sessionUID.Store(&mine)

	var got [][]byte
	tr := newTestTransport(&got)

	frame := transport.EncodeBatch([][]byte{[]byte("one"), []byte("two"), []byte("three")})
	encoded := base64.StdEncoding.EncodeToString(frame)
	msg := `{"type":"fast","subtype":"view","data":{"sessionUID":"22222222-2222-4222-8222-222222222222",` +
		`"cursorPosition":{"x":"` + encoded + `","y":123}}}`
	tr.handleMessage(sess, []byte(msg))

	if len(got) != 3 {
		t.Fatalf("expected 3 packets, got %d: %q", len(got), got)
	}
	for i, want := range []string{"one", "two", "three"} {
		if string(got[i]) != want {
			t.Errorf("packet %d = %q, want %q", i, got[i], want)
		}
	}
}

func TestHandleViewIgnoresOwnEchoJunkAndBoardState(t *testing.T) {
	mine := "11111111-1111-4111-8111-111111111111"
	sess := testSession(t)
	sess.sessionUID.Store(&mine)

	var got [][]byte
	tr := newTestTransport(&got)

	echo := `{"type":"fast","subtype":"view","data":{"sessionUID":"` + mine + `","cursorPosition":{"x":"` +
		base64.StdEncoding.EncodeToString([]byte("self")) + `","y":123}}}`
	notBase64 := `{"type":"fast","subtype":"view","data":{"sessionUID":"22222222-2222-4222-8222-222222222222","cursorPosition":{"x":"!!!not base64!!!","y":123}}}`
	otherSubtype := `{"type":"fast","subtype":"select","data":{"sessionUID":"22222222-2222-4222-8222-222222222222","selectedGroups":[]}}`
	notJSON := `<html>error</html>`
	desk := `{"type":"descResponse","status":"success","data":"{\"entities\":[]}"` + strings.Repeat(`,"x":1`, 5000) + `}"`
	users := `{"type":"boardUsersResponse","status":"success","data":{"users":[{"name":"Guest"}]}}`

	for _, m := range []string{echo, notBase64, otherSubtype, notJSON, desk, users} {
		tr.handleMessage(sess, []byte(m))
	}
	if len(got) != 0 {
		t.Fatalf("expected no deliveries, got %#v", got)
	}
}

func writerSocket(t *testing.T) (*websocket.Conn, <-chan []byte) {
	t.Helper()
	frames := make(chan []byte, 16)
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			_, msg, err := c.ReadMessage()
			if err != nil {
				return
			}
			frames <- msg
		}
	}))
	t.Cleanup(srv.Close)

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn, frames
}

func TestPendingHandshakeDoesNotDisconnectOnTraffic(t *testing.T) {
	conn, frames := writerSocket(t)
	tr := NewTransport("", transport.DefaultConfig())
	defer tr.Stop()
	sess := &mtsSession{Conn: conn}
	tr.session.Store(sess)
	tr.flush([][]byte{{1}}, 3)
	if err := sess.sendJSON(map[string]interface{}{"type": "init"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-frames:
	case <-time.After(time.Second):
		t.Fatal("handshake socket was closed")
	}
}

func TestReconnectDrainsEveryBatchInOrderWithoutNewTraffic(t *testing.T) {
	conn, frames := writerSocket(t)
	tr := NewTransport("", transport.DefaultConfig())
	defer tr.Stop()
	tr.batchCount = 2
	tr.stashReady = make(chan struct{}, 1)
	tr.flush([][]byte{{1}, {2}, {3}, {4}, {5}}, 15)
	sess := &mtsSession{Conn: conn}
	uid := "session"
	sess.sessionUID.Store(&uid)
	tr.session.Store(sess)
	tr.stashReady <- struct{}{}
	go tr.writerLoop()
	deadline := time.After(time.Second)
	for want := byte(1); want <= 5; {
		select {
		case raw := <-frames:
			encoded, _, ok := parseCursorPayload(raw)
			if !ok {
				t.Fatalf("invalid frame %s", raw)
			}
			frame, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				t.Fatal(err)
			}
			pkts, err := transport.DecodeBatch(frame)
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range pkts {
				if len(p) != 1 || p[0] != want {
					t.Fatalf("got %v want %d", p, want)
				}
				want++
			}
		case <-deadline:
			t.Fatalf("stalled waiting for packet %d", want)
		}
	}
}

func TestRepeatedHandshakeWithQueuedTraffic(t *testing.T) {
	tr := NewTransport("", transport.DefaultConfig())
	tr.stashReady = make(chan struct{}, 1)
	tr.batchCount = 1
	go tr.writerLoop()
	defer tr.Stop()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		c.SetReadDeadline(time.Now().Add(5 * time.Second))
		for _, want := range []string{"init", "deskRequest", "boardLoaded", "boardUsersRequest", "fast", "fast"} {
			var msg mtsEnvelope
			if err := c.ReadJSON(&msg); err != nil || msg.Type != want {
				t.Errorf("want %s, got %s: %v", want, msg.Type, err)
				return
			}
			if want == "init" {
				tr.flush([][]byte{{1}, {2}}, 6)
				if err := c.WriteJSON(map[string]string{"type": "initResponse", "sessionUID": "local"}); err != nil {
					t.Error(err)
					return
				}
			}
		}
	}))
	defer srv.Close()
	for i := 0; i < 3; i++ {
		ok, err := tr.dialAndServe(i, mtsInfo{pageOrigin: srv.URL}, "ws"+strings.TrimPrefix(srv.URL, "http"), "local")
		if !ok || tr.session.Load() != nil {
			t.Fatalf("session %d: established=%v, error=%v", i, ok, err)
		}
	}
}

func TestWriterLoopCoalescesIntoOneFrame(t *testing.T) {
	conn, frames := writerSocket(t)
	sessionUID := "33333333-3333-4333-8333-333333333333"
	sess := &mtsSession{Info: mtsInfo{token: "tok", guestName: "guest_test"}, Conn: conn}
	sess.sessionUID.Store(&sessionUID)

	tr := NewTransport("", transport.DefaultConfig())
	tr.session.Store(sess)
	go tr.writerLoop()
	defer tr.Stop()

	const packets = 20
	for i := 0; i < packets; i++ {
		pkt := []byte(strings.Repeat(string(rune('a'+i)), 64))
		if err := tr.Send(pkt); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}

	var delivered [][]byte
	frameCount := 0
	deadline := time.After(10 * time.Second)
collect:
	for {
		select {
		case raw := <-frames:
			frameCount++
			var env struct {
				Subtype string `json:"subtype"`
				Data    struct {
					CursorPosition struct {
						X string `json:"x"`
					} `json:"cursorPosition"`
				} `json:"data"`
			}
			if err := json.Unmarshal(raw, &env); err != nil {
				t.Fatalf("frame is not JSON: %v", err)
			}
			if env.Subtype != "view" {
				t.Fatalf("unexpected subtype %q", env.Subtype)
			}
			frame, err := base64.StdEncoding.DecodeString(env.Data.CursorPosition.X)
			if err != nil {
				t.Fatalf("cursor payload is not base64: %v", err)
			}
			if !transport.IsBatchFrame(frame) {
				t.Fatalf("cursor payload is not a batch frame: first byte 0x%02x", frame[0])
			}
			pkts, err := transport.DecodeBatch(frame)
			if err != nil {
				t.Fatalf("decode batch: %v", err)
			}
			delivered = append(delivered, pkts...)
			if len(delivered) >= packets {
				break collect
			}
		case <-deadline:
			t.Fatalf("timed out with %d/%d packets delivered", len(delivered), packets)
		}
	}

	drainTimer := time.NewTimer(300 * time.Millisecond)
drain:
	for {
		select {
		case <-frames:
			frameCount++
		case <-drainTimer.C:
			break drain
		}
	}
	drainTimer.Stop()

	for i := 0; i < packets; i++ {
		want := strings.Repeat(string(rune('a'+i)), 64)
		if string(delivered[i]) != want {
			t.Fatalf("packet %d = %q, want %q", i, delivered[i], want)
		}
	}
	if frameCount >= packets {
		t.Fatalf("%d packets went out as %d frames, expected coalescing", packets, frameCount)
	}
	t.Logf("%d packets coalesced into %d cursor frames", packets, frameCount)
}

func TestFlushStashesWhileDisconnected(t *testing.T) {
	tr := NewTransport("", transport.DefaultConfig())
	defer tr.Stop()

	pkts := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	tr.flush(pkts, 5)

	tr.stashMu.Lock()
	stashed := len(tr.stash)
	tr.stashMu.Unlock()
	if stashed != len(pkts) {
		t.Fatalf("stashed %d packets, want %d", stashed, len(pkts))
	}

	big := make([]byte, mtsStashBytes)
	tr.flush([][]byte{big}, len(big))
	tr.stashMu.Lock()
	after := tr.stashLen
	tr.stashMu.Unlock()
	if after > mtsStashBytes {
		t.Fatalf("stash grew to %d bytes, cap is %d", after, mtsStashBytes)
	}
}

func TestStashConcurrentAccess(t *testing.T) {
	tr := NewTransport("", transport.DefaultConfig())
	defer tr.Stop()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				tr.stashPackets([][]byte{[]byte("x")}, 1)
				tr.stashMu.Lock()
				tr.stash = nil
				tr.stashLen = 0
				tr.stashMu.Unlock()
			}
		}()
	}
	wg.Wait()
}
