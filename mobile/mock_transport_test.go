package mobile

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/registry"
)

type mockTransport struct {
	url       string
	isExit    bool
	mu        sync.Mutex
	conn      net.Conn
	cb        func([]byte)
	running   bool
	connected atomic.Bool
	bytesIn   atomic.Uint64
	bytesOut  atomic.Uint64
}

var mockListeners = struct {
	sync.Mutex
	m map[string]*mockTransport
}{m: map[string]*mockTransport{}}

func newMockTransport(url string, isExit bool) *mockTransport {
	return &mockTransport{url: url, isExit: isExit}
}

func (m *mockTransport) attach(conn net.Conn) {
	m.mu.Lock()
	m.conn = conn
	m.mu.Unlock()
	m.connected.Store(true)
	go m.readLoop(conn)
}

func (m *mockTransport) readLoop(conn net.Conn) {
	var hdr [4]byte
	for {
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			m.connected.Store(false)
			return
		}
		n := binary.BigEndian.Uint32(hdr[:])
		buf := make([]byte, n)
		if _, err := io.ReadFull(conn, buf); err != nil {
			m.connected.Store(false)
			return
		}
		m.bytesIn.Add(uint64(n))
		m.mu.Lock()
		cb := m.cb
		m.mu.Unlock()
		if cb != nil {
			cb(buf)
		}
	}
}

func (m *mockTransport) Start() error {
	m.mu.Lock()
	m.running = true
	m.mu.Unlock()
	if m.isExit {
		mockListeners.Lock()
		mockListeners.m[m.url] = m
		mockListeners.Unlock()
		return nil
	}
	mockListeners.Lock()
	peer := mockListeners.m[m.url]
	mockListeners.Unlock()
	if peer == nil {
		m.mu.Lock()
		m.running = false
		m.mu.Unlock()
		return fmt.Errorf("mock: no exit listening on %s", m.url)
	}
	a, b := net.Pipe()
	peer.attach(b)
	m.attach(a)
	return nil
}

func (m *mockTransport) Stop() error {
	m.mu.Lock()
	m.running = false
	conn := m.conn
	m.conn = nil
	m.mu.Unlock()
	m.connected.Store(false)
	if conn != nil {
		_ = conn.Close()
	}
	if m.isExit {
		mockListeners.Lock()
		if mockListeners.m[m.url] == m {
			delete(mockListeners.m, m.url)
		}
		mockListeners.Unlock()
	}
	return nil
}

func (m *mockTransport) Send(data []byte) error {
	m.mu.Lock()
	conn := m.conn
	running := m.running
	m.mu.Unlock()
	if !running || conn == nil || !m.connected.Load() {
		return fmt.Errorf("mock: not connected")
	}
	frame := make([]byte, 4+len(data))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(data)))
	copy(frame[4:], data)
	if _, err := conn.Write(frame); err != nil {
		return err
	}
	m.bytesOut.Add(uint64(len(data)))
	return nil
}

func (m *mockTransport) Receive(cb func([]byte)) {
	m.mu.Lock()
	m.cb = cb
	m.mu.Unlock()
}

func (m *mockTransport) IsConnected() bool { return m.connected.Load() }

func (m *mockTransport) Stats() transport.TransportStats {
	return transport.TransportStats{
		BytesSent:     m.bytesOut.Load(),
		BytesReceived: m.bytesIn.Load(),
		Connected:     m.connected.Load(),
	}
}

func installMockFactory(t *testing.T) {
	t.Helper()
	prev := rawTransportFactory
	rawTransportFactory = func(typ, url string, params map[string]interface{}, opts registry.Options) (transport.Transport, error) {
		if typ == "mock" {
			return newMockTransport(url, opts.IsExit), nil
		}
		return registry.New(typ, url, params, opts)
	}
	t.Cleanup(func() { rawTransportFactory = prev })
}
