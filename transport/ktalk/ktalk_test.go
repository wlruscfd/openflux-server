package ktalk

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

func TestDefaultDisplayNameIsNeutral(t *testing.T) {
	tr := NewTransport("https://example.ktalk.ru/room", nil, transport.DefaultConfig())
	if strings.Contains(tr.displayName, "OpenFlux") {
		t.Fatalf("default display name contains brand: %q", tr.displayName)
	}
	if !strings.HasPrefix(tr.displayName, "Гость ") || len(tr.displayName) != len("Гость ")+4 {
		t.Fatalf("unexpected default display name: %q", tr.displayName)
	}
}

func TestExplicitDisplayNameIsPreserved(t *testing.T) {
	tr := NewTransport("https://example.ktalk.ru/room", map[string]interface{}{"name": "Мой гость"}, transport.DefaultConfig())
	if tr.displayName != "Мой гость" {
		t.Fatalf("explicit display name changed: %q", tr.displayName)
	}
}

func TestRejectInvalidConferenceLinks(t *testing.T) {
	for _, room := range []string{"http://example.ktalk.ru/test", "https://example.ktalk.ru.invalid/test", "https://example.ktalk.ru/", "https://user@example.ktalk.ru/test"} {
		tr := NewTransport(room, nil, transport.DefaultConfig())
		if err := tr.Start(); err == nil {
			tr.Stop()
			t.Fatalf("accepted %q", room)
		}
	}
}

func TestNextElement(t *testing.T) {
	buf := "<open xmlns='urn:ietf:params:xml:ns:xmpp-framing' to='meet.jitsi'/>" +
		"<features xmlns=\"http://etherx.jabber.org/streams\"><mechanisms><mechanism>ANONYMOUS</mechanism></mechanisms></features>" +
		"<iq type=\"result\" id=\"b1\"><jid>anon@meet.jitsi/x</jid></iq>"
	var elems []string
	for {
		elem, rest, ok := nextElement(buf)
		if !ok {
			break
		}
		elems = append(elems, elem)
		buf = rest
	}
	if len(elems) != 3 {
		t.Fatalf("got %d elements, want 3: %q", len(elems), elems)
	}
	if elems[0] != "<open xmlns='urn:ietf:params:xml:ns:xmpp-framing' to='meet.jitsi'/>" {
		t.Errorf("open element = %q", elems[0])
	}
	if elementText(elems[2], "jid") != "anon@meet.jitsi/x" {
		t.Errorf("jid = %q", elementText(elems[2], "jid"))
	}
	if elementAttr(elems[2], "id") != "b1" {
		t.Errorf("id = %q", elementAttr(elems[2], "id"))
	}
}

func TestNextElementPartial(t *testing.T) {
	elem, rest, ok := nextElement("<message to='r@muc' type='groupchat'><body>OFX1.a.1.QUJD")
	if ok || elem != "" {
		t.Fatalf("a partial element must wait: %q %v", elem, ok)
	}
	full := rest + "PC9ib2R5PjwvbWVzc2FnZT4=" // not parsed here, just bytes
	_ = full
	complete := "<message to='r@muc' type='groupchat'><body>OFX1.a.1.QUJD</body></message>"
	elem, rest, ok = nextElement(complete + "<presence")
	if !ok || rest != "<presence" {
		t.Fatalf("complete element not split: %q %q %v", elem, rest, ok)
	}
}

func TestFrameSplitRoundtrip(t *testing.T) {
	segments := [][]byte{
		[]byte("first segment"),
		bytes.Repeat([]byte{7}, 300),
		{},
	}
	framed := frameSegments(segments[:2])
	got := splitSegments(framed)
	if len(got) != 2 {
		t.Fatalf("got %d segments, want 2", len(got))
	}
	for i := range got {
		if !bytes.Equal(got[i], segments[i]) {
			t.Errorf("segment %d mismatch", i)
		}
	}
	truncated := framed[:len(framed)-3]
	if n := len(splitSegments(truncated)); n != 1 {
		t.Errorf("a truncated tail must be dropped, got %d segments", n)
	}
}

func TestPeekConsumeSegments(t *testing.T) {
	pending := [][]byte{[]byte("aaaa"), []byte("bbbb"), []byte("cccc")}
	segments, total := peekSegments(pending, 6)
	if total != 6 || len(segments) != 2 || string(segments[1]) != "bb" {
		t.Fatalf("peek = %d %q", total, segments)
	}
	if len(pending) != 3 {
		t.Fatalf("peek must not consume")
	}
	pending = consumeSegments(pending, 6)
	if len(pending) != 2 || string(pending[0]) != "bb" || string(pending[1]) != "cccc" {
		t.Fatalf("consume left %q", pending)
	}
}

func TestHandleMessageDeliversAndDedupes(t *testing.T) {
	tr := NewTransport("https://example.ktalk.ru/room", nil, transport.DefaultConfig())
	tr.sid = "MYSID"
	var got [][]byte
	tr.Receive(func(p []byte) { got = append(got, append([]byte(nil), p...)) })

	seg1 := []byte("one")
	seg2 := []byte("two")
	payload := frameSegments([][]byte{seg1, seg2})
	mk := func(sid string, seq int) string {
		body := dataPrefix + sid + "." + itoa(seq) + "." + base64.StdEncoding.EncodeToString(payload)
		return "<message from='room@muc/peer' type='groupchat'><body>" + body + "</body></message>"
	}

	tr.handleMessage(mk("PEER", 1))
	if len(got) != 2 || !bytes.Equal(got[0], seg1) || !bytes.Equal(got[1], seg2) {
		t.Fatalf("first message: %q", got)
	}
	tr.handleMessage(mk("PEER", 1))
	if len(got) != 2 {
		t.Fatalf("duplicate seq must be dropped, got %d segments", len(got))
	}
	tr.handleMessage(mk("MYSID", 2))
	if len(got) != 2 {
		t.Fatalf("own sid must be ignored, got %d segments", len(got))
	}
	tr.handleMessage(mk("PEER", 2))
	if len(got) != 4 {
		t.Fatalf("next seq must be delivered, got %d segments", len(got))
	}
}

func TestMalformedMessageKeepsSequence(t *testing.T) {
	tr := NewTransport("https://m12fcbi1.ktalk.ru/room", nil, transport.DefaultConfig())
	tr.sid = "MYSID"
	var got [][]byte
	tr.Receive(func(p []byte) { got = append(got, append([]byte(nil), p...)) })

	tr.handleMessage("<message type='groupchat'><body>" + dataPrefix + "PEER.5.!!!!notbase64</body></message>")
	payload := frameSegments([][]byte{[]byte("ok")})
	tr.handleMessage("<message type='groupchat'><body>" + dataPrefix + "PEER.5." + base64.StdEncoding.EncodeToString(payload) + "</body></message>")
	if len(got) != 1 || string(got[0]) != "ok" {
		t.Fatalf("valid frame after malformed one was dropped: %q", got)
	}
	truncated := payload[:len(payload)-1]
	tr.handleMessage("<message type='groupchat'><body>" + dataPrefix + "PEER.6." + base64.StdEncoding.EncodeToString(truncated) + "</body></message>")
	tr.handleMessage("<message type='groupchat'><body>" + dataPrefix + "PEER.6." + base64.StdEncoding.EncodeToString(payload) + "</body></message>")
	if len(got) != 2 {
		t.Fatalf("valid frame after truncated one was dropped: %q", got)
	}
}

func TestWhitespaceKeepaliveDoesNotGrowBuffer(t *testing.T) {
	rx := "   \n\t"
	elem, rest, ok := nextElement(rx)
	if ok || elem != "" {
		t.Fatalf("whitespace parsed as element: %q", elem)
	}
	if rest != "" {
		t.Fatalf("whitespace not trimmed: %q", rest)
	}
}

func TestHeartbeatIgnored(t *testing.T) {
	tr := NewTransport("https://example.ktalk.ru/room", nil, transport.DefaultConfig())
	tr.sid = "MYSID"
	tr.handleMessage("<message type='groupchat'><body>" + heartbeatPrefix + "PEER.123</body></message>")
	tr.mu.Lock()
	_, seen := tr.hbSeen["PEER"]
	tr.mu.Unlock()
	if !seen {
		t.Fatal("peer heartbeat not recorded")
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}
