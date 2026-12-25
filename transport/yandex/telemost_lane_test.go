package yandex

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/p1neappleXpress/OpenFlux/transport"
)

func TestTelemostSessionIsolation(t *testing.T) {
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	hello := make(chan struct{}, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		c.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, _, err = c.ReadMessage(); err != nil {
			t.Error(err)
			return
		}
		hello <- struct{}{}
		c.ReadMessage()
	}))
	defer srv.Close()
	cfg := transport.DefaultConfig()
	lane := NewTelemostTransport("", "", true, cfg)
	if err := lane.BaseTransport.Start(); err != nil {
		t.Fatal(err)
	}
	defer lane.Stop()
	var old *telemostSession
	for i, id := range []string{"first", "second"} {
		s := newTelemostSession("", "", true, cfg)
		s.peerID = id
		s.mediaServerURL = "ws" + strings.TrimPrefix(srv.URL, "http")
		ended := make(chan error, 1)
		go func() { ended <- lane.serve(context.Background(), s) }()
		select {
		case <-hello:
		case <-time.After(3 * time.Second):
			t.Fatal("missing hello")
		}
		if lane.IsConnected() {
			t.Fatal("socket without media reported as ready")
		}
		s.SetConnected(true)
		if lane.IsConnected() {
			t.Fatal("signaling without publisher reported as ready")
		}
		s.trackReady.Store(true)
		if old != nil {
			old.ForceReconnect()
		}
		if !lane.IsConnected() || lane.LaneID() != id {
			t.Fatal("wrong session after reconnect")
		}
		s.stats.BytesReceived.Add(123)
		lane.ForceReconnect()
		select {
		case <-ended:
		case <-time.After(3 * time.Second):
			t.Fatal("reconnect stuck")
		}
		if lane.IsConnected() || lane.LaneID() != "" || s.IsRunning() {
			t.Fatal("stale session")
		}
		if st := lane.Stats(); st.BytesReceived != uint64((i+1)*123) {
			t.Fatal(st)
		}
		old = s
	}
}

func TestTelemostGroupLifetime(t *testing.T) {
	g := NewTelemostGroup("", "", 2, true, transport.DefaultConfig())
	g.begin()
	g.begin()
	done := g.done
	g.end()
	select {
	case <-done:
		t.Fatal("remaining lane lost its watcher")
	default:
	}
	g.end()
	select {
	case <-done:
	default:
		t.Fatal("group watcher leaked")
	}
	l := g.lanes[0]
	l.Stop()
	if err := l.Start(); err == nil || l.IsRunning() {
		t.Fatal("lane started after stop")
	}
}

func TestTelemostJoinFailureClass(t *testing.T) {
	for _, code := range []telemostHTTPError{400, 401, 403, 404} {
		if !permanentJoinFailure(code) {
			t.Fatal(code)
		}
	}
	for _, code := range []telemostHTTPError{408, 429, 500, 502, 503} {
		if permanentJoinFailure(code) {
			t.Fatal(code)
		}
	}
}
