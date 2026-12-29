package nodetunnel

import (
	"bytes"
	"log"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

type stubTransport struct{}

func (stubTransport) Start() error                    { return nil }
func (stubTransport) Stop() error                     { return nil }
func (stubTransport) Send([]byte) error               { return nil }
func (stubTransport) Receive(func([]byte))            {}
func (stubTransport) IsConnected() bool               { return true }
func (stubTransport) Stats() transport.TransportStats { return transport.TransportStats{} }

func minimalTCPPacket() []byte {
	p := make([]byte, 40)
	p[0] = 0x45
	p[2] = 0
	p[3] = 40
	p[8] = 64
	p[9] = 6
	p[12], p[13], p[14], p[15] = 10, 10, 10, 2
	p[16], p[17], p[18], p[19] = 10, 10, 10, 1
	p[20], p[21] = 0x12, 0x34
	p[22], p[23] = 0x00, 0x50
	p[32] = 0x50
	p[33] = 0x02
	return p
}

func TestCloseDoesNotRaceWithInjectInbound(t *testing.T) {
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(old)
	packet := minimalTCPPacket()
	for i := 0; i < 20; i++ {
		tun := NewTCPTunnelMode(stubTransport{}, true, ExitModeProxy)
		var wg sync.WaitGroup
		stop := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					tun.tunnelEP.InjectInbound(packet)
				}
			}
		}()
		time.Sleep(time.Millisecond)
		tun.Close()
		close(stop)
		wg.Wait()
		tun.Close()
	}
	if strings.Contains(buf.String(), "recovered from a panic") {
		t.Fatalf("close raced with inbound dispatch: %s", buf.String())
	}
}
