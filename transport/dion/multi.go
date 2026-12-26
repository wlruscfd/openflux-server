package dion

import (
	"strings"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

type MultiTransport struct {
	*transport.StripedTransport
	lanes []*Transport
}

func (m *MultiTransport) SetEventCallback(fn func(code, detail string)) {
	m.StripedTransport.SetEventCallback(fn)
	for _, lane := range m.lanes {
		l := lane
		l.SetEventCallback(func(code, detail string) {
			if code == transport.EventRetrying && strings.Contains(detail, "dion_error|") && fn != nil {
				fn(code, detail)
			}
		})
	}
}

func newMultiTransport(lanes []*Transport, wire []transport.Transport) *MultiTransport {
	stripe := transport.NewStripedTransport(wire)
	stripe.SetReliableIngress(true)
	return &MultiTransport{
		StripedTransport: stripe,
		lanes:            lanes,
	}
}

func (m *MultiTransport) Lanes() []*Transport {
	out := make([]*Transport, len(m.lanes))
	copy(out, m.lanes)
	return out
}

func (m *MultiTransport) LaneStats() []LaneStat {
	out := make([]LaneStat, 0, len(m.lanes))
	for _, l := range m.lanes {
		out = append(out, l.LaneStat())
	}
	return out
}

func (t *Transport) LaneStat() LaneStat {
	st := t.Stats()
	local, remote := "", ""
	if s := t.session.Load(); s != nil {
		if link := s.currentLink(); link != nil {
			local, remote = link.selectedPair()
		}
	}
	return LaneStat{
		Lane:          t.opts.Lane,
		Connected:     t.IsConnected(),
		BytesSent:     st.BytesSent,
		BytesReceived: st.BytesReceived,
		PacketsSent:   st.PacketsSent,
		PacketsRecv:   st.PacketsRecv,
		Reconnects:    st.Reconnects,
		LocalType:     local,
		RemoteType:    remote,
	}
}
