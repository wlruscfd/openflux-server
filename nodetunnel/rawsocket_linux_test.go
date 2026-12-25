package nodetunnel

import "testing"

func TestRawReaderGoroutinesStaysWithinBounds(t *testing.T) {
	n := rawReaderGoroutines()
	if n < 2 || n > 8 {
		t.Fatalf("rawReaderGoroutines() = %d, want between 2 and 8", n)
	}
}

func TestRawSocketEndpointCloseOnlySweepsItsOwnPorts(t *testing.T) {
	core := &rawSocketCore{}
	a := &RawSocketEndpoint{core: core}
	b := &RawSocketEndpoint{core: core}
	core.flows.outbound(a, flowPacket(6, 1, 443, 40000, false))
	core.flows.outbound(b, flowPacket(6, 2, 443, 40000, false))
	a.Close()
	if core.flows.inbound(flowPacket(6, 1, 443, 40000, true)) != nil || core.flows.inbound(flowPacket(6, 2, 443, 40000, true)) != b {
		t.Fatal("wrong endpoint after close")
	}
}
