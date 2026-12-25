package yandex

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

type telemostHTTPError int

func (e telemostHTTPError) Error() string { return fmt.Sprintf("telemost: HTTP %d", int(e)) }
func permanentJoinFailure(err error) bool {
	code, ok := err.(telemostHTTPError)
	return ok && code >= 400 && code < 500 && code != 408 && code != 429
}

type TelemostTransport struct {
	*transport.BaseTransport
	cookies, conferenceURL string
	isExitNode             bool
	group                  *TelemostGroup
	index                  int
	active                 atomic.Pointer[telemostSession]
	source                 atomic.Pointer[func(int) [][]byte]
	mu                     sync.Mutex
	stopped                bool
	cancel                 context.CancelFunc
	totals                 transport.TransportStats
}

func NewTelemostTransport(cookies, conferenceURL string, isExitNode bool, config transport.TransportConfig) *TelemostTransport {
	return &TelemostTransport{BaseTransport: transport.NewBaseTransport(config), cookies: cookies, conferenceURL: conferenceURL, isExitNode: isExitNode}
}

func (t *TelemostTransport) Start() error {
	t.mu.Lock()
	if t.stopped || t.cancel != nil {
		t.mu.Unlock()
		return fmt.Errorf("telemost: already started")
	}
	if err := t.BaseTransport.Start(); err != nil {
		t.mu.Unlock()
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.cancel = cancel
	t.mu.Unlock()
	first, err := t.join(ctx, t.conferenceURL)
	if err != nil && (ctx.Err() != nil || t.conferenceURL == "" || permanentJoinFailure(err)) {
		t.Stop()
		return fmt.Errorf("failed to get connection info: %w", err)
	}
	if t.group != nil {
		t.group.begin()
	}
	utils.SafeGo("telemost.lane", func() { t.run(ctx, first, err) })
	return nil
}

func (t *TelemostTransport) join(ctx context.Context, room string) (*telemostSession, error) {
	s := newTelemostSession(t.cookies, room, t.isExitNode, t.GetConfig())
	if room == "" || t.cookies != "" {
		s.userID = extractUserIDFromCookie(t.cookies)
	}
	if room == "" && s.userID == "" {
		return nil, fmt.Errorf("failed to extract user ID from cookies")
	}
	if err := s.getConnectionInfo(ctx); err != nil {
		return nil, err
	}
	if t.group != nil {
		s.lane = &stripeLane{group: t.group, index: t.index, parts: map[string]tmPart{}, lastReq: -1}
		if t.group.camera {
			s.publishKind = kindCamera
		}
	}
	s.Receive(func(p []byte) {
		if t.active.Load() == s && s.IsRunning() {
			t.CallReceive(p)
		}
	})
	s.SetFrameSource(func(max int) [][]byte {
		if src := t.source.Load(); src != nil && t.active.Load() == s && s.IsRunning() {
			return (*src)(max)
		}
		return nil
	})
	return s, nil
}

func (t *TelemostTransport) run(ctx context.Context, s *telemostSession, err error) {
	if t.group != nil {
		defer t.group.end()
	}
	defer t.Stop()
	room := t.conferenceURL
	if s != nil {
		room = s.conferenceURL
	}
	attempts := 0
	for ctx.Err() == nil {
		if s != nil {
			started := time.Now()
			err = t.serve(ctx, s)
			if time.Since(started) > 30*time.Second {
				attempts = 0
			}
		}
		for ctx.Err() == nil {
			attempts++
			if attempts >= t.GetConfig().MaxReconnectAttempts {
				return
			}
			wait := reconnectBackoff(attempts)
			if permanentJoinFailure(err) {
				return
			}
			if err == telemostHTTPError(429) {
				wait = max(wait, time.Minute)
			}
			if isProviderKick(err) {
				wait = providerKickBackoff()
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
			t.mu.Lock()
			t.totals.Reconnects++
			t.mu.Unlock()
			s, err = t.join(ctx, room)
			if err == nil {
				break
			}
		}
	}
}

func (t *TelemostTransport) serve(ctx context.Context, s *telemostSession) (err error) {
	if err = s.BaseTransport.Start(); err != nil {
		return err
	}
	t.active.Store(s)
	defer func() {
		s.BaseTransport.Stop()
		s.ForceReconnect()
		if s.publisherPC != nil {
			s.publisherPC.Close()
		}
		if s.subscriberPC != nil {
			s.subscriberPC.Close()
		}
		t.mu.Lock()
		t.active.CompareAndSwap(s, nil)
		addSessionStats(&t.totals, s.Stats())
		t.mu.Unlock()
		if p := recover(); p != nil {
			utils.Debugf("[Telemost] session interrupted (%T)", p)
			err = fmt.Errorf("telemost: session interrupted")
		}
	}()
	return s.serveWS(ctx)
}

func (t *TelemostTransport) Stop() error {
	t.mu.Lock()
	t.stopped = true
	if t.cancel != nil {
		t.cancel()
	}
	t.mu.Unlock()
	t.BaseTransport.Stop()
	t.ForceReconnect()
	return nil
}

func (t *TelemostTransport) ForceReconnect() {
	if s := t.active.Load(); s != nil {
		s.ForceReconnect()
	}
}

func (t *TelemostTransport) IsConnected() bool {
	s := t.active.Load()
	return t.IsRunning() && s != nil && s.IsConnected() && (!s.publishKind.publishes() || s.trackReady.Load())
}

func (t *TelemostTransport) Send(p []byte) error {
	if s := t.active.Load(); s != nil && s.IsRunning() {
		return s.Send(p)
	}
	return fmt.Errorf("telemost: disconnected")
}

func (t *TelemostTransport) SetFrameSource(f func(int) [][]byte) { t.source.Store(&f) }

func (t *TelemostTransport) LaneID() string {
	if s := t.active.Load(); s != nil {
		return s.peerID
	}
	return ""
}

func (t *TelemostTransport) UplinkLoss() float64 {
	if s := t.active.Load(); s != nil {
		return s.UplinkLoss()
	}
	return 0
}

func (t *TelemostTransport) UplinkReceived() uint64 {
	if s := t.active.Load(); s != nil {
		return s.UplinkReceived()
	}
	return 0
}

func addSessionStats(total *transport.TransportStats, v transport.TransportStats) {
	total.BytesSent += v.BytesSent
	total.BytesReceived += v.BytesReceived
	total.PacketsSent += v.PacketsSent
	total.PacketsRecv += v.PacketsRecv
}

func (t *TelemostTransport) Stats() transport.TransportStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.totals
	if s := t.active.Load(); s != nil {
		addSessionStats(&st, s.Stats())
	}
	st.Connected = t.IsConnected()
	st.Uptime = t.BaseTransport.Stats().Uptime
	return st
}
