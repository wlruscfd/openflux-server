package nodetunnel

import (
	"encoding/binary"
	"testing"
	"time"
)

func flowPacket(proto, peer byte, service, port uint16, reply bool) []byte {
	size := 40
	if proto == 17 {
		size = 28
	}
	p := make([]byte, size)
	p[0], p[9] = 0x45, proto
	binary.BigEndian.PutUint16(p[2:], uint16(size))
	if reply {
		p[15] = peer
		port, service = service, port
	} else {
		p[19] = peer
	}
	binary.BigEndian.PutUint16(p[20:], port)
	binary.BigEndian.PutUint16(p[22:], service)
	if proto == 6 {
		p[32], p[33] = 0x50, 2
		binary.BigEndian.PutUint32(p[24:], 41)
		if reply {
			p[33] = 0x12
			binary.BigEndian.PutUint32(p[28:], 42)
		}
	} else {
		p[25] = 8
	}
	return p
}

func TestRawFlowsIndependentReplies(t *testing.T) {
	var r rawFlows
	a, b := new(RawSocketEndpoint), new(RawSocketEndpoint)
	for _, tc := range []struct {
		proto, peer byte
		service     uint16
		owner       *RawSocketEndpoint
	}{
		{6, 1, 443, a}, {6, 2, 443, b}, {6, 1, 22, b}, {17, 1, 443, b},
	} {
		if !r.outbound(tc.owner, flowPacket(tc.proto, tc.peer, tc.service, 40000, false)) {
			t.Fatal(tc)
		}
	}
	for i := 0; i < 2; i++ {
		if r.inbound(flowPacket(6, 1, 443, 40000, true)) != a || r.inbound(flowPacket(6, 2, 443, 40000, true)) != b || r.inbound(flowPacket(6, 1, 22, 40000, true)) != b || r.inbound(flowPacket(17, 1, 443, 40000, true)) != b {
			t.Fatal("same port misrouted")
		}
	}
	if r.inbound(flowPacket(6, 3, 443, 40000, true)) != nil {
		t.Fatal("unknown peer")
	}
	p := flowPacket(6, 1, 443, 40000, true)
	p[31]++
	if r.inbound(p) != nil {
		t.Fatal("wrong SYN ACK")
	}
}

func TestRawFlowsIdenticalTupleAndClose(t *testing.T) {
	var r rawFlows
	a, b := new(RawSocketEndpoint), new(RawSocketEndpoint)
	syn := func(owner *RawSocketEndpoint) uint16 {
		p := flowPacket(6, 1, 443, 40000, false)
		if !r.outbound(owner, p) {
			t.Fatal("no mapping")
		}
		return binary.BigEndian.Uint16(p[20:])
	}
	first, second := syn(a), syn(b)
	if first == second || syn(b) != second {
		t.Fatal(first, second)
	}
	for port, owner := range map[uint16]*RawSocketEndpoint{first: a, second: b} {
		p := flowPacket(6, 1, 443, port, true)
		if r.inbound(p) != owner || binary.BigEndian.Uint16(p[22:]) != 40000 {
			t.Fatal("return port not restored")
		}
	}
	fin := flowPacket(6, 1, 443, 40000, false)
	fin[33] = 0x11
	if !r.outbound(a, fin) {
		t.Fatal("FIN")
	}
	r.prune(nil, time.Now().Add(time.Minute))
	if len(r.clients) != 2 {
		t.Fatal("lost half-closed flow")
	}
	r.prune(a, time.Time{})
	if r.inbound(flowPacket(6, 1, 443, first, true)) != nil || r.inbound(flowPacket(6, 1, 443, second, true)) != b {
		t.Fatal("wrong owner removed")
	}
	r.prune(nil, time.Now().Add(3*time.Hour))
	if len(r.clients)+len(r.replies) != 0 {
		t.Fatal("stale routes")
	}
}

func TestRawFlowsRejectTruncatedHeaders(t *testing.T) {
	var r rawFlows
	a := new(RawSocketEndpoint)
	for _, proto := range []byte{6, 17} {
		p := flowPacket(proto, 1, 443, 40000, false)
		for i := range p {
			if r.outbound(a, p[:i]) || r.inbound(p[:i]) != nil {
				t.Fatalf("accepted %d bytes", i)
			}
		}
	}
}
