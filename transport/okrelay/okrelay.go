package okrelay

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/turn/v5"
	"golang.org/x/crypto/hkdf"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/okturn"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

const (
	PacketHello   = byte(1)
	PacketWelcome = byte(2)
	PacketData    = byte(3)

	nonceLen  = 32
	tagLen    = 16
	MTU       = 1200
	replayWin = 64
)

type ConnFactory func(ctx context.Context) (net.PacketConn, net.Addr, error)

type ClientTransport struct {
	*transport.BaseTransport

	secret  string
	factory ConnFactory

	mu      sync.Mutex
	conn    net.PacketConn
	peer    net.Addr
	send    [32]byte
	recv    [32]byte
	ctr     atomic.Uint64
	replay  replayWindow
	lastRecv atomic.Int64
}

func NewClient(link, relayAddr, secret string, cfg transport.TransportConfig) *ClientTransport {
	return NewClientWithAuth(link, relayAddr, secret, "", "", cfg)
}

func NewClientWithAuth(link, relayAddr, secret, authToken, cookies string, cfg transport.TransportConfig) *ClientTransport {
	return NewClientWithFactory(secret, cfg, turnFactory(link, relayAddr, authToken, cookies))
}

func NewClientWithFactory(secret string, cfg transport.TransportConfig, factory ConnFactory) *ClientTransport {
	return &ClientTransport{
		BaseTransport: transport.NewBaseTransport(cfg),
		secret:        secret,
		factory:       factory,
	}
}

func (c *ClientTransport) Start() error {
	if c.factory == nil {
		return errors.New("okrelay: no connection factory")
	}
	if err := c.BaseTransport.Start(); err != nil {
		return err
	}
	go c.connectLoop()
	return nil
}

func (c *ClientTransport) Stop() error {
	c.BaseTransport.Stop()
	c.closeSession()
	return nil
}

func (c *ClientTransport) connectLoop() {
	delay := time.Second
	for c.IsRunning() {
		c.EmitEvent(transport.EventConnecting, "")
		conn, peer, err := c.handshake()
		if err != nil {
			if c.IsRunning() {
				utils.Debugf("[OKRELAY] handshake failed: %v", err)
				c.EmitEvent(transport.EventRetrying, err.Error())
			}
			if !c.sleep(delay) {
				return
			}
			delay *= 2
			if delay > 30*time.Second {
				delay = 30 * time.Second
			}
			continue
		}

		delay = time.Second
		c.SetConnected(true)
		c.EmitEvent(transport.EventConnected, "")
		utils.Debugf("[OKRELAY] session established, peer=%s", peer)

		go c.keepaliveLoop(conn, peer)
		c.readLoop(conn, peer)
		c.SetConnected(false)
		c.closeSession()
		if !c.IsRunning() {
			return
		}
		c.RecordReconnect()
	}
}

func (c *ClientTransport) handshake() (net.PacketConn, net.Addr, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	conn, peer, err := c.factory(ctx)
	if err != nil {
		return nil, nil, err
	}

	clientNonce := make([]byte, nonceLen)
	if _, err := rand.Read(clientNonce); err != nil {
		conn.Close()
		return nil, nil, err
	}
	hello := helloPacket(c.secret, clientNonce)

	buf := make([]byte, 2048)
	for attempt := 0; attempt < 5; attempt++ {
		if _, err := conn.WriteTo(hello, peer); err != nil {
			conn.Close()
			return nil, nil, err
		}
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		n, from, err := conn.ReadFrom(buf)
		if err != nil {
			continue
		}
		if n < 1+nonceLen+tagLen || buf[0] != PacketWelcome {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			continue
		}
		serverNonce := buf[1 : 1+nonceLen]
		tag := buf[1+nonceLen : 1+nonceLen+tagLen]
		if !hmac.Equal(tag, welcomeTag(c.secret, clientNonce, serverNonce)) {
			continue
		}
		send, recv := deriveKeys(c.secret, clientNonce, serverNonce)
		c.mu.Lock()
		c.conn = conn
		c.peer = from
		c.send = send
		c.recv = recv
		c.ctr.Store(0)
		c.mu.Unlock()
		c.replay = replayWindow{}
		return conn, from, nil
	}
	conn.Close()
	return nil, nil, errors.New("okrelay: no authenticated welcome")
}

func (c *ClientTransport) readLoop(conn net.PacketConn, peer net.Addr) {
	buf := make([]byte, 65535)
	for c.IsRunning() {
		_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		n, from, err := conn.ReadFrom(buf)
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			if c.IsRunning() {
				utils.Debugf("[OKRELAY] read error: %v", err)
			}
			return
		}
		if n < 1+8 {
			continue
		}
		if buf[0] != PacketData {
			continue
		}
		ctr := binary.BigEndian.Uint64(buf[1:9])
		if !c.replay.ok(ctr) {
			utils.Debugf("[OKRELAY] replay dropped ctr=%d", ctr)
			continue
		}
		plain, err := transport.Open(c.recv, buf[1:n])
		if err != nil {
			utils.Debugf("[OKRELAY] decrypt failed from %s: %v", from, err)
			continue
		}
		c.lastRecv.Store(time.Now().Unix())
		if len(plain) == 0 {
			continue
		}
		c.RecordReceive(len(plain))
		c.CallReceive(plain)
	}
}

func (c *ClientTransport) keepaliveLoop(conn net.PacketConn, peer net.Addr) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-c.Done():
			return
		case <-ticker.C:
			if err := c.Send(nil); err != nil {
				return
			}
		}
	}
}

func (c *ClientTransport) Send(data []byte) error {
	c.mu.Lock()
	conn := c.conn
	peer := c.peer
	send := c.send
	c.mu.Unlock()
	if conn == nil || peer == nil {
		return errors.New("okrelay: not connected")
	}
	sealed, err := transport.Seal(send, c.ctr.Add(1), data)
	if err != nil {
		return err
	}
	packet := make([]byte, 1+len(sealed))
	packet[0] = PacketData
	copy(packet[1:], sealed)
	if _, err := conn.WriteTo(packet, peer); err != nil {
		return err
	}
	if len(data) > 0 {
		c.RecordSend(len(data))
	}
	return nil
}

func (c *ClientTransport) closeSession() {
	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	c.peer = nil
	c.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

func (c *ClientTransport) sleep(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-c.Done():
		return false
	case <-timer.C:
		return true
	}
}

type ListenerTransport struct {
	*transport.BaseTransport

	secret     string
	listenAddr string

	mu     sync.Mutex
	conn   *net.UDPConn
	peer   *net.UDPAddr
	send   [32]byte
	recv   [32]byte
	ctr    atomic.Uint64
	replay replayWindow
	lastRecv atomic.Int64
}

func NewListener(listenAddr, secret string, cfg transport.TransportConfig) *ListenerTransport {
	return &ListenerTransport{
		BaseTransport: transport.NewBaseTransport(cfg),
		secret:        secret,
		listenAddr:    listenAddr,
	}
}

func (l *ListenerTransport) Start() error {
	addr, err := net.ResolveUDPAddr("udp", l.listenAddr)
	if err != nil {
		return fmt.Errorf("resolve listen addr %q: %w", l.listenAddr, err)
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", l.listenAddr, err)
	}
	l.mu.Lock()
	l.conn = conn
	l.mu.Unlock()
	if err := l.BaseTransport.Start(); err != nil {
		conn.Close()
		return err
	}
	go l.readLoop(conn)
	return nil
}

func (l *ListenerTransport) Stop() error {
	l.BaseTransport.Stop()
	l.mu.Lock()
	conn := l.conn
	l.conn = nil
	l.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
	return nil
}

func (l *ListenerTransport) readLoop(conn *net.UDPConn) {
	buf := make([]byte, 65535)
	for l.IsRunning() {
		_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		n, from, err := conn.ReadFromUDP(buf)
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			if l.IsRunning() {
				utils.Debugf("[OKRELAY] listener read error: %v", err)
			}
			return
		}
		if n < 1 {
			continue
		}
		switch buf[0] {
		case PacketHello:
			l.handleHello(conn, from, buf[1:n])
		case PacketData:
			l.handleData(conn, from, buf[1:n])
		}
	}
}

func (l *ListenerTransport) handleHello(conn *net.UDPConn, from *net.UDPAddr, payload []byte) {
	if len(payload) < nonceLen+tagLen {
		return
	}
	clientNonce := payload[:nonceLen]
	tag := payload[nonceLen : nonceLen+tagLen]
	if !hmac.Equal(tag, helloTag(l.secret, clientNonce)) {
		utils.Debugf("[OKRELAY] hello with a bad tag from %s", from)
		return
	}
	serverNonce := make([]byte, nonceLen)
	if _, err := rand.Read(serverNonce); err != nil {
		return
	}
	welcome := welcomePacket(l.secret, clientNonce, serverNonce)
	if _, err := conn.WriteToUDP(welcome, from); err != nil {
		return
	}
	send, recv := deriveKeys(l.secret, clientNonce, serverNonce)

	l.mu.Lock()
	l.peer = from
	l.send = recv
	l.recv = send
	l.ctr.Store(0)
	l.mu.Unlock()
	l.replay = replayWindow{}
	l.lastRecv.Store(time.Now().Unix())
	if !l.IsConnected() {
		l.SetConnected(true)
		l.EmitEvent(transport.EventConnected, "")
	}
	utils.Debugf("[OKRELAY] session from %s", from)
}

func (l *ListenerTransport) handleData(conn *net.UDPConn, from *net.UDPAddr, payload []byte) {
	if len(payload) < 8 {
		return
	}
	l.mu.Lock()
	peer := l.peer
	recv := l.recv
	l.mu.Unlock()
	if peer == nil || from.String() != peer.String() {
		return
	}
	ctr := binary.BigEndian.Uint64(payload[:8])
	if !l.replay.ok(ctr) {
		utils.Debugf("[OKRELAY] replay dropped ctr=%d", ctr)
		return
	}
	plain, err := transport.Open(recv, payload)
	if err != nil {
		utils.Debugf("[OKRELAY] decrypt failed: %v", err)
		return
	}
	l.lastRecv.Store(time.Now().Unix())
	if len(plain) == 0 {
		return
	}
	l.RecordReceive(len(plain))
	l.CallReceive(plain)
}

func (l *ListenerTransport) Send(data []byte) error {
	l.mu.Lock()
	conn := l.conn
	peer := l.peer
	send := l.send
	l.mu.Unlock()
	if conn == nil {
		return errors.New("okrelay: listener not started")
	}
	if peer == nil {
		return errors.New("okrelay: peer not learned yet")
	}
	sealed, err := transport.Seal(send, l.ctr.Add(1), data)
	if err != nil {
		return err
	}
	packet := make([]byte, 1+len(sealed))
	packet[0] = PacketData
	copy(packet[1:], sealed)
	if _, err := conn.WriteToUDP(packet, peer); err != nil {
		return err
	}
	if len(data) > 0 {
		l.RecordSend(len(data))
	}
	return nil
}

func (l *ListenerTransport) LocalAddr() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn == nil {
		return ""
	}
	return l.conn.LocalAddr().String()
}

func helloPacket(secret string, clientNonce []byte) []byte {
	out := make([]byte, 1+nonceLen+tagLen)
	out[0] = PacketHello
	copy(out[1:], clientNonce)
	copy(out[1+nonceLen:], helloTag(secret, clientNonce))
	return out
}

func welcomePacket(secret string, clientNonce, serverNonce []byte) []byte {
	out := make([]byte, 1+nonceLen+tagLen)
	out[0] = PacketWelcome
	copy(out[1:], serverNonce)
	copy(out[1+nonceLen:], welcomeTag(secret, clientNonce, serverNonce))
	return out
}

func helloTag(secret string, clientNonce []byte) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte("okrelay hello"))
	mac.Write(clientNonce)
	return mac.Sum(nil)[:tagLen]
}

func welcomeTag(secret string, clientNonce, serverNonce []byte) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte("okrelay welcome"))
	mac.Write(clientNonce)
	mac.Write(serverNonce)
	return mac.Sum(nil)[:tagLen]
}

func deriveKeys(secret string, clientNonce, serverNonce []byte) (send, recv [32]byte) {
	salt := make([]byte, 0, len(clientNonce)+len(serverNonce))
	salt = append(salt, clientNonce...)
	salt = append(salt, serverNonce...)
	base := sha256.Sum256(append([]byte(secret), salt...))
	c2s := hkdfKey(base[:], "okrelay c2s")
	s2c := hkdfKey(base[:], "okrelay s2c")
	return c2s, s2c
}

func hkdfKey(base []byte, info string) [32]byte {
	var out [32]byte
	r := hkdfReader(base, info)
	_, _ = io.ReadFull(r, out[:])
	return out
}

type replayWindow struct {
	max   uint64
	seen  uint64
	start bool
}

func (w *replayWindow) ok(ctr uint64) bool {
	if !w.start {
		w.start = true
		w.max = ctr
		w.seen = 1
		return true
	}
	if ctr > w.max {
		shift := ctr - w.max
		if shift >= replayWin {
			w.seen = 1
		} else {
			w.seen = w.seen<<shift | 1
		}
		w.max = ctr
		return true
	}
	diff := w.max - ctr
	if diff >= replayWin {
		return false
	}
	bit := uint64(1) << diff
	if w.seen&bit != 0 {
		return false
	}
	w.seen |= bit
	return true
}

func turnFactory(link, relayAddr, authToken, cookies string) ConnFactory {
	return func(ctx context.Context) (net.PacketConn, net.Addr, error) {
		creds, err := okturn.FetchWith(ctx, link, okturn.Options{AuthToken: authToken, Cookies: cookies})
		if err != nil {
			return nil, nil, fmt.Errorf("fetch turn credentials: %w", err)
		}
		serverAddr, err := firstTurnAddr(creds.URLs)
		if err != nil {
			return nil, nil, err
		}
		peer, err := net.ResolveUDPAddr("udp4", relayAddr)
		if err != nil {
			return nil, nil, fmt.Errorf("resolve relay address %q: %w", relayAddr, err)
		}
		socket, err := net.ListenPacket("udp4", ":0")
		if err != nil {
			return nil, nil, err
		}
		client, err := turn.NewClient(&turn.ClientConfig{
			TURNServerAddr: serverAddr,
			Username:       creds.Username,
			Password:       creds.Password,
			Conn:           socket,
		})
		if err != nil {
			socket.Close()
			return nil, nil, err
		}
		if err := client.Listen(); err != nil {
			client.Close()
			socket.Close()
			return nil, nil, err
		}
		alloc, err := client.Allocate()
		if err != nil {
			client.Close()
			socket.Close()
			return nil, nil, err
		}
		wrapped := &turnConn{PacketConn: alloc, onClose: func() {
			client.Close()
			socket.Close()
		}}
		return wrapped, peer, nil
	}
}

func firstTurnAddr(urls []string) (string, error) {
	for _, raw := range urls {
		s := raw
		if i := strings.IndexByte(s, '?'); i >= 0 {
			s = s[:i]
		}
		if strings.HasPrefix(s, "turn:") {
			return strings.TrimPrefix(s, "turn:"), nil
		}
	}
	return "", errors.New("okrelay: no usable turn: URL")
}

func hkdfReader(base []byte, info string) io.Reader {
	return hkdf.New(sha256.New, base, nil, []byte(info))
}

type turnConn struct {
	net.PacketConn
	once    sync.Once
	onClose func()
}

func (c *turnConn) Close() error {
	err := c.PacketConn.Close()
	c.once.Do(c.onClose)
	return err
}
