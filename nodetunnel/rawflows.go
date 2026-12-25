package nodetunnel

import (
	"encoding/binary"
	"sync"
	"time"
)

type rawRoute struct {
	peer           [4]byte
	peerPort, port uint16
	proto          byte
}

type rawClient struct {
	rawRoute
	owner *RawSocketEndpoint
}

type rawFlow struct {
	client                                  rawClient
	wire                                    rawRoute
	syn                                     uint32
	established, localFin, remoteFin, reset bool
	expires                                 time.Time
}

type rawFlows struct {
	mu      sync.Mutex
	clients map[rawClient]*rawFlow
	replies map[rawRoute]*rawFlow
	next    uint16
}

func rawPayload(packet []byte) []byte {
	if len(packet) < 20 || packet[0]>>4 != 4 || binary.BigEndian.Uint16(packet[6:8])&0x3fff != 0 {
		return nil
	}
	h := int(packet[0]&15) * 4
	if h < 20 || h > len(packet) {
		return nil
	}
	p := packet[h:]
	switch packet[9] {
	case 6:
		if len(p) < 20 || p[12]>>4 < 5 || int(p[12]>>4)*4 > len(p) {
			return nil
		}
	case 17:
		if len(p) < 8 {
			return nil
		}
	default:
		return nil
	}
	return p
}

func (f *rawFlow) touch(p []byte, outbound bool, now time.Time) {
	if f.wire.proto == 17 {
		f.expires = now.Add(3 * time.Minute)
		return
	}
	if p[13]&4 != 0 {
		f.reset = true
	}
	if p[13]&1 != 0 {
		if outbound {
			f.localFin = true
		} else {
			f.remoteFin = true
		}
	}
	switch {
	case f.reset || f.localFin && f.remoteFin:
		f.expires = now.Add(30 * time.Second)
	case !f.established:
		f.expires = now.Add(2 * time.Minute)
	case f.localFin || f.remoteFin:
		f.expires = now.Add(5 * time.Minute)
	default:
		f.expires = now.Add(2*time.Hour + 10*time.Minute)
	}
}

func (r *rawFlows) outbound(owner *RawSocketEndpoint, packet []byte) bool {
	p := rawPayload(packet)
	if p == nil {
		return false
	}
	key := rawClient{rawRoute{[4]byte(packet[16:20]), binary.BigEndian.Uint16(p[2:4]), binary.BigEndian.Uint16(p), packet[9]}, owner}
	r.mu.Lock()
	defer r.mu.Unlock()
	f := r.clients[key]
	syn := key.proto == 6 && p[13]&0x12 == 2
	if f == nil {
		if key.proto == 6 && !syn {
			return false
		}
		if r.clients == nil {
			r.clients = make(map[rawClient]*rawFlow)
			r.replies = make(map[rawRoute]*rawFlow)
		}
		wire := key.rawRoute
		for attempts := 0; r.replies[wire] != nil; attempts++ {
			if attempts >= 16384 {
				return false
			}
			r.next++
			if r.next < 49152 {
				r.next = 49152
			}
			wire.port = r.next
		}
		f = &rawFlow{client: key, wire: wire}
		r.clients[key] = f
		r.replies[wire] = f
	}
	if syn {
		seq := binary.BigEndian.Uint32(p[4:])
		if seq != f.syn || f.reset || f.localFin || f.remoteFin {
			*f = rawFlow{client: key, wire: f.wire, syn: seq}
		}
	}
	f.touch(p, true, time.Now())
	binary.BigEndian.PutUint16(p, f.wire.port)
	return true
}

func (r *rawFlows) inbound(packet []byte) *RawSocketEndpoint {
	p := rawPayload(packet)
	if p == nil {
		return nil
	}
	key := rawRoute{[4]byte(packet[12:16]), binary.BigEndian.Uint16(p), binary.BigEndian.Uint16(p[2:4]), packet[9]}
	r.mu.Lock()
	defer r.mu.Unlock()
	f := r.replies[key]
	if f == nil {
		return nil
	}
	if key.proto == 6 && p[13]&2 != 0 {
		if p[13]&16 == 0 || binary.BigEndian.Uint32(p[8:]) != f.syn+1 {
			return nil
		}
		f.established = true
	}
	f.touch(p, false, time.Now())
	binary.BigEndian.PutUint16(p[2:], f.client.port)
	return f.client.owner
}

func (r *rawFlows) prune(owner *RawSocketEndpoint, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, f := range r.clients {
		if key.owner == owner || owner == nil && !now.Before(f.expires) {
			delete(r.clients, key)
			delete(r.replies, f.wire)
		}
	}
}
