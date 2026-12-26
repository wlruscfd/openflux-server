package dion

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/p1neappleXpress/OpenFlux/transport/internal/rtcnet"
	"strings"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"

	"github.com/p1neappleXpress/OpenFlux/utils"
)

const (
	dcSignalPrefix = "OFD2:"
	dcLabel        = "oflx"
	dcID           = 1024
	dcOfferRetry   = 5 * time.Second
	dcOfferTimeout = 90 * time.Second
)

type dcSignal struct {
	Kind          string  `json:"k"`
	Tag           string  `json:"t"`
	Gen           int     `json:"g,omitempty"`
	N             int     `json:"n,omitempty"`
	R             int     `json:"r,omitempty"`
	Q             string  `json:"q,omitempty"`
	Lane          int     `json:"l,omitempty"`
	SDP           string  `json:"d,omitempty"`
	Candidate     string  `json:"c,omitempty"`
	SDPMid        *string `json:"m,omitempty"`
	SDPMLineIndex *uint16 `json:"i,omitempty"`
}

func encodeDCSignal(sig dcSignal) string {
	raw, err := json.Marshal(sig)
	if err != nil {
		return ""
	}
	return dcSignalPrefix + base64.RawURLEncoding.EncodeToString(raw)
}

func decodeDCSignal(text string) (dcSignal, bool) {
	if len(text) <= len(dcSignalPrefix) || text[:len(dcSignalPrefix)] != dcSignalPrefix {
		return dcSignal{}, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(text[len(dcSignalPrefix):])
	if err != nil {
		return dcSignal{}, false
	}
	var sig dcSignal
	if err := json.Unmarshal(raw, &sig); err != nil || sig.Kind == "" || sig.Tag == "" {
		return dcSignal{}, false
	}
	return sig, true
}

type dcLink struct {
	sigMu        sync.Mutex
	mu           sync.Mutex
	pc           *webrtc.PeerConnection
	dc           *webrtc.DataChannel
	myTag        string
	gen          int
	remoteGen    int
	peerTag      string
	isOfferer    bool
	opened       bool
	closed       bool
	started      time.Time
	stop         chan struct{}
	restartTimer *time.Timer
	restarts     int
	lastRemote   string
	pending      []dcSignal
	offerSeq     int
	replySeq     int
	appliedOffer int
	offerID      string
	replyID      string
	lastOfferAt  time.Time
	lane         int
	selMu        sync.Mutex
	selLocal     string
	selRemote    string

	sendSignal func(string)
	onPacket   func([]byte)
	onOpen     func()
	onClose    func()
}

type dcLinkOptions struct {
	ice  []webrtc.ICEServer
	lane int
}

func newDCLink(ice []webrtc.ICEServer, myTag string, isOfferer bool, sendSignal func(string), onPacket func([]byte), onOpen, onClose func()) (*dcLink, error) {
	return newDCLinkWithOptions(dcLinkOptions{ice: ice}, myTag, isOfferer, sendSignal, onPacket, onOpen, onClose)
}

func newDCLinkWithOptions(opts dcLinkOptions, myTag string, isOfferer bool, sendSignal func(string), onPacket func([]byte), onOpen, onClose func()) (*dcLink, error) {
	network, err := rtcnet.New()
	if err != nil {
		return nil, err
	}
	var settings webrtc.SettingEngine
	settings.SetNet(network)
	api := webrtc.NewAPI(webrtc.WithSettingEngine(settings))
	pc, err := api.NewPeerConnection(webrtc.Configuration{ICEServers: opts.ice})
	if err != nil {
		return nil, err
	}
	l := &dcLink{
		pc:         pc,
		myTag:      myTag,
		isOfferer:  isOfferer,
		lane:       opts.lane,
		started:    time.Now(),
		stop:       make(chan struct{}),
		sendSignal: sendSignal,
		onPacket:   onPacket,
		onOpen:     onOpen,
		onClose:    onClose,
	}

	neg, id := true, uint16(dcID)
	dc, err := pc.CreateDataChannel(dcLabel, &webrtc.DataChannelInit{Negotiated: &neg, ID: &id})
	if err != nil {
		pc.Close()
		return nil, err
	}
	l.attachDC(dc)

	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		utils.Debugf("[DION] peer connection state: %s", state)
		l.mu.Lock()
		stale := l.closed
		l.mu.Unlock()
		if stale {
			return
		}
		switch state {
		case webrtc.PeerConnectionStateFailed:
			if l.isOfferer {
				l.armIceRestart()
			} else {
				l.close()
			}
		case webrtc.PeerConnectionStateClosed:
			l.close()
		case webrtc.PeerConnectionStateConnected:
			l.mu.Lock()
			l.restarts = 0
			if l.restartTimer != nil {
				l.restartTimer.Stop()
				l.restartTimer = nil
			}
			l.mu.Unlock()
		case webrtc.PeerConnectionStateDisconnected:
			l.armIceRestart()
		}
	})
	pc.SCTP().Transport().ICETransport().OnSelectedCandidatePairChange(func(pair *webrtc.ICECandidatePair) {
		if pair == nil || pair.Local == nil || pair.Remote == nil {
			return
		}
		l.setSelectedPair(pair.Local.Typ.String(), pair.Remote.Typ.String())
		utils.Debugf("[DION] selected ICE pair lane=%d: %s:%d/%v <-> %s:%d/%v",
			l.lane, pair.Local.Address, pair.Local.Port, pair.Local.Typ,
			pair.Remote.Address, pair.Remote.Port, pair.Remote.Typ)
	})
	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			return
		}
		utils.Debugf("[DION] local candidate lane=%d: %v %s %s:%d rel=%s:%d", l.lane, c.Typ, c.Protocol, c.Address, c.Port, c.RelatedAddress, c.RelatedPort)
	})
	return l, nil
}

func (l *dcLink) setSelectedPair(localType, remoteType string) {
	l.selMu.Lock()
	l.selLocal, l.selRemote = localType, remoteType
	l.selMu.Unlock()
}

func (l *dcLink) selectedPair() (string, string) {
	l.selMu.Lock()
	local, remote := l.selLocal, l.selRemote
	l.selMu.Unlock()
	if local != "" && remote != "" {
		return local, remote
	}
	if l.pc == nil {
		return local, remote
	}
	pair, err := l.pc.SCTP().Transport().ICETransport().GetSelectedCandidatePair()
	if err != nil || pair == nil || pair.Local == nil || pair.Remote == nil {
		return local, remote
	}
	local, remote = pair.Local.Typ.String(), pair.Remote.Typ.String()
	l.setSelectedPair(local, remote)
	return local, remote
}

func (l *dcLink) laneNumber() int {
	if l.lane <= 1 {
		return 1
	}
	return l.lane
}

func signalLane(lane int) int {
	if lane <= 1 {
		return 1
	}
	return lane
}

// armIceRestart gives a disconnected connection one grace period before an
// ICE restart, and a second one before it is torn down: consent freshness
// expires after ~30s of a silent path, and treating that transient state as
// fatal closed a working data channel (the 33s disconnect).
func (l *dcLink) armIceRestart() {
	l.mu.Lock()
	if l.restartTimer != nil {
		l.restartTimer.Stop()
		l.restartTimer = nil
	}
	l.mu.Unlock()
	l.armIceRestartAfter(10 * time.Second)
}

func (l *dcLink) armIceRestartAfter(delay time.Duration) {
	l.mu.Lock()
	if l.closed || l.restartTimer != nil {
		l.mu.Unlock()
		return
	}
	l.restartTimer = time.AfterFunc(delay, func() {
		l.mu.Lock()
		l.restartTimer = nil
		closed := l.closed
		pc := l.pc
		offerer := l.isOfferer
		l.mu.Unlock()
		if closed || pc == nil {
			return
		}
		state := pc.ConnectionState()
		switch state {
		case webrtc.PeerConnectionStateConnecting, webrtc.PeerConnectionStateDisconnected, webrtc.PeerConnectionStateFailed:
			if !offerer {
				return
			}
			l.mu.Lock()
			n := l.restarts
			l.restarts++
			l.mu.Unlock()
			if n >= 2 {
				l.close()
				return
			}
			utils.Debugf("[DION] ICE restart after %s", state)
			if err := l.offerRestart(); err != nil {
				utils.Debugf("[DION] ICE restart offer failed: %v", err)
				l.close()
			}
		}
	})
	l.mu.Unlock()
}

func (l *dcLink) attachDC(dc *webrtc.DataChannel) {
	l.mu.Lock()
	l.dc = dc
	l.mu.Unlock()
	dc.OnOpen(func() {
		l.mu.Lock()
		l.opened = true
		l.mu.Unlock()
		if l.onOpen != nil {
			l.onOpen()
		}
	})
	dc.OnClose(func() {
		defer l.close()
		l.mu.Lock()
		l.opened = false
		l.mu.Unlock()
		if l.onClose != nil {
			l.onClose()
		}
	})
	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		if l.onPacket != nil {
			l.onPacket(msg.Data)
		}
	})
}

func (l *dcLink) emitSignal(sig dcSignal) {
	if l.lane > 1 {
		sig.Lane = l.lane
	}
	text := encodeDCSignal(sig)
	if text == "" || l.sendSignal == nil {
		return
	}
	utils.Debugf("[DION] emit %s lane=%d gen=%d n=%d r=%d", sig.Kind, sig.Lane, sig.Gen, sig.N, sig.R)
	l.sendSignal(text)
}

func (l *dcLink) isOpen() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.opened && !l.closed
}

func (l *dcLink) send(p []byte) error {
	l.mu.Lock()
	dc := l.dc
	opened := l.opened && !l.closed
	l.mu.Unlock()
	if dc == nil || !opened {
		return fmt.Errorf("dion: data channel is not open")
	}
	return dc.Send(p)
}

func (l *dcLink) signalLocal(desc webrtc.SessionDescription) error {
	gathered := webrtc.GatheringCompletePromise(l.pc)
	if err := l.pc.SetLocalDescription(desc); err != nil {
		return err
	}
	select {
	case <-l.stop:
		return fmt.Errorf("dion: closed")
	case <-gathered:
	case <-time.After(10 * time.Second):
	}
	return l.repeatLocal()
}
func (l *dcLink) repeatLocal() error {
	desc := l.pc.LocalDescription()
	if desc == nil {
		return fmt.Errorf("dion: no local description")
	}
	l.mu.Lock()
	seq, reply := l.offerSeq, l.replySeq
	offerID, replyID := l.offerID, l.replyID
	l.mu.Unlock()
	sig := dcSignal{Kind: desc.Type.String(), Tag: l.myTag, Gen: l.gen, SDP: desc.SDP}
	if desc.Type == webrtc.SDPTypeOffer {
		sig.N = seq
		sig.Q = offerID
	} else {
		sig.R = reply
		sig.Q = replyID
	}
	l.emitSignal(sig)
	return nil
}
func (l *dcLink) offer() error {
	offer, err := l.pc.CreateOffer(nil)
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.offerSeq++
	l.offerID = randHex(12)
	l.lastOfferAt = time.Now()
	l.mu.Unlock()
	return l.signalLocal(offer)
}

func (l *dcLink) offerRestart() error {
	offer, err := l.pc.CreateOffer(&webrtc.OfferOptions{ICERestart: true})
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.offerSeq++
	l.offerID = randHex(12)
	l.lastOfferAt = time.Now()
	l.mu.Unlock()
	return l.signalLocal(offer)
}

func (l *dcLink) answerTo(sig dcSignal) error {
	if l.remoteCertChanged(sig.SDP) {
		utils.Debugf("[DION] remote certificate changed, restarting link")
		l.close()
		return nil
	}
	if err := l.pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: sig.SDP}); err != nil {
		return err
	}
	answer, err := l.pc.CreateAnswer(nil)
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.replySeq = sig.N
	l.replyID = sig.Q
	l.appliedOffer = sig.N
	l.mu.Unlock()
	if err := l.signalLocal(answer); err != nil {
		return err
	}
	l.mu.Lock()
	l.peerTag = sig.Tag
	l.remoteGen = sig.Gen
	l.lastRemote = sig.SDP
	l.mu.Unlock()
	l.flushPending(sig.Tag)
	return nil
}

func (l *dcLink) acceptAnswer(sig dcSignal) error {
	if l.remoteCertChanged(sig.SDP) {
		utils.Debugf("[DION] remote certificate changed, restarting link")
		l.close()
		return nil
	}
	if err := l.pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: sig.SDP}); err != nil {
		return err
	}
	l.mu.Lock()
	l.peerTag = sig.Tag
	l.remoteGen = sig.Gen
	l.lastRemote = sig.SDP
	l.mu.Unlock()
	utils.Debugf("[DION] answer accepted gen=%d", sig.R)
	l.flushPending(sig.Tag)
	l.armIceRestartAfter(15 * time.Second)
	return nil
}

func (l *dcLink) addCandidate(sig dcSignal) error {
	if sig.Candidate == "" {
		return nil
	}
	l.mu.Lock()
	ready := l.pc.RemoteDescription() != nil
	if !ready {
		l.pending = append(l.pending, sig)
		l.mu.Unlock()
		return nil
	}
	l.mu.Unlock()
	return l.pc.AddICECandidate(webrtc.ICECandidateInit{Candidate: sig.Candidate, SDPMid: sig.SDPMid, SDPMLineIndex: sig.SDPMLineIndex})
}

func sdpFingerprint(sdp string) string {
	for _, line := range strings.Split(sdp, "\n") {
		line = strings.ToLower(strings.TrimSpace(line))
		if strings.HasPrefix(line, "a=fingerprint:") {
			return strings.Join(strings.Fields(line[len("a=fingerprint:"):]), "")
		}
	}
	return ""
}

func (l *dcLink) remoteCertChanged(sdp string) bool {
	l.mu.Lock()
	last := l.lastRemote
	l.mu.Unlock()
	if last == "" || sdp == "" {
		return false
	}
	before, after := sdpFingerprint(last), sdpFingerprint(sdp)
	return before != "" && after != "" && before != after
}

func (l *dcLink) flushPending(tag string) {
	l.mu.Lock()
	list := l.pending
	l.pending = nil
	l.mu.Unlock()
	for _, sig := range list {
		if sig.Tag != tag {
			continue
		}
		if err := l.addCandidate(sig); err != nil {
			utils.Debugf("[DION] add buffered candidate failed: %v", err)
		}
	}
}

func (l *dcLink) retryLoop() {
	jitter := time.Duration(uint64(l.myTag[len(l.myTag)-1])%16) * 125 * time.Millisecond
	select {
	case <-time.After(jitter):
	case <-l.stop:
		return
	}
	if l.isOfferer {
		if err := l.offer(); err != nil {
			l.close()
			return
		}
	}
	ticker := time.NewTicker(dcOfferRetry)
	defer ticker.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-ticker.C:
			if l.isOpen() {
				return
			}
			if time.Since(l.started) > dcOfferTimeout {
				l.close()
				return
			}
			l.mu.Lock()
			peer := l.peerTag
			lastOffer := l.lastOfferAt
			l.mu.Unlock()
			if l.isOfferer {
				var err error
				state := l.pc.SignalingState()
				if peer == "" {
					if time.Since(lastOffer) > 30*time.Second && state == webrtc.SignalingStateStable {
						err = l.offerRestart()
					} else {
						err = l.repeatLocal()
					}
				} else if state == webrtc.SignalingStateHaveLocalOffer {
					err = l.repeatLocal()
				}
				if err != nil {
					utils.Debugf("[DION] offer retry failed: %v", err)
				}
			}
		}
	}
}

func (l *dcLink) close() {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.closed = true
	l.opened = false
	pc := l.pc
	stop := l.stop
	l.mu.Unlock()
	close(stop)
	if pc != nil {
		pc.Close()
	}
}

func (link *dcLink) handleSignal(sig dcSignal) {
	link.sigMu.Lock()
	defer link.sigMu.Unlock()
	link.mu.Lock()
	peerTag := link.peerTag
	closed := link.closed
	link.mu.Unlock()
	if closed || sig.Tag == link.myTag {
		return
	}
	if signalLane(sig.Lane) != link.laneNumber() {
		return
	}
	if peerTag != "" && peerTag != sig.Tag && !(sig.Kind == "answer" && link.isOfferer) {
		return
	}
	if sig.SDP != "" {
		for _, line := range strings.Split(sig.SDP, "\n") {
			if strings.HasPrefix(line, "a=candidate:") {
				utils.Debugf("[DION] remote candidate: %s", strings.TrimSpace(line))
			}
		}
	}
	switch sig.Kind {
	case "offer":
		if link.isOfferer {
			return
		}
		link.mu.Lock()
		remoteGen := link.remoteGen
		applied := link.appliedOffer
		last := link.lastRemote
		link.mu.Unlock()
		if sig.Gen != 0 && remoteGen != 0 {
			if sig.Gen < remoteGen {
				utils.Debugf("[DION] stale offer ignored (gen %d < %d)", sig.Gen, remoteGen)
				return
			}
			if sig.Gen > remoteGen {
				utils.Debugf("[DION] exit link restarted (gen %d -> %d), renegotiating", remoteGen, sig.Gen)
				link.close()
				return
			}
		}
		if sig.N != 0 && applied != 0 {
			if sig.N < applied {
				return
			}
			if sig.N == applied {
				if sig.SDP == last && link.pc.LocalDescription() != nil {
					_ = link.repeatLocal()
				}
				return
			}
		}
		if link.pc.SignalingState() != webrtc.SignalingStateStable {
			_ = link.repeatLocal()
			return
		}
		if sig.N == 0 && sig.SDP == last && link.pc.LocalDescription() != nil {
			_ = link.repeatLocal()
			return
		}
		if err := link.answerTo(sig); err != nil {
			utils.Debugf("[DION] answer failed: %v", err)
		}
	case "answer":
		if !link.isOfferer || link.pc.SignalingState() != webrtc.SignalingStateHaveLocalOffer {
			return
		}
		link.mu.Lock()
		seq := link.offerSeq
		last := link.lastRemote
		offerID := link.offerID
		link.mu.Unlock()
		if sig.R != 0 && seq != 0 && sig.R != seq {
			utils.Debugf("[DION] stale answer ignored (r=%d want=%d)", sig.R, seq)
			return
		}
		if sig.Q != "" && offerID != "" && sig.Q != offerID {
			utils.Debugf("[DION] answer for another offer ignored")
			return
		}
		if sig.SDP == last {
			return
		}
		if err := link.acceptAnswer(sig); err != nil {
			utils.Debugf("[DION] accept answer failed: %v", err)
		}
	case "reset":
		if !link.isOfferer || link.isOpen() {
			return
		}
		link.mu.Lock()
		peer := link.peerTag
		link.mu.Unlock()
		if peer == "" || peer != sig.Tag {
			return
		}
		utils.Debugf("[DION] client requested link restart")
		link.close()
	case "ice":
		if err := link.addCandidate(sig); err != nil {
			utils.Debugf("[DION] add candidate failed: %v", err)
		}
	}
}

func parseIceServers(params json.RawMessage) []webrtc.ICEServer {
	var p struct {
		IceServers []struct {
			URLs       []string `json:"urls"`
			Username   string   `json:"username"`
			Credential string   `json:"credential"`
		} `json:"ice_servers"`
	}
	if err := json.Unmarshal(params, &p); err != nil {
		return nil
	}
	servers := make([]webrtc.ICEServer, 0, len(p.IceServers))
	for _, srv := range p.IceServers {
		if len(srv.URLs) == 0 {
			continue
		}
		servers = append(servers, webrtc.ICEServer{URLs: srv.URLs, Username: srv.Username, Credential: srv.Credential})
	}
	return servers
}
