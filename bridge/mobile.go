// Package mobile is the sole entry point bound into an Android .aar via `gomobile bind`; it stays a thin facade since gomobile only bridges a small set of types.
package mobile

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/p1neappleXpress/OpenFlux/gateway"
	"github.com/p1neappleXpress/OpenFlux/nodetunnel"
	"github.com/p1neappleXpress/OpenFlux/socks5"
	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/avito"
	"github.com/p1neappleXpress/OpenFlux/transport/cupsonline"
	"github.com/p1neappleXpress/OpenFlux/transport/dion"
	"github.com/p1neappleXpress/OpenFlux/transport/mailru"
	"github.com/p1neappleXpress/OpenFlux/transport/mts"
	"github.com/p1neappleXpress/OpenFlux/transport/okrelay"
	"github.com/p1neappleXpress/OpenFlux/transport/oneme"
	"github.com/p1neappleXpress/OpenFlux/transport/registry"
	"github.com/p1neappleXpress/OpenFlux/transport/yandex"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

var originalResolver = net.DefaultResolver

// The "oneme" (MAX) transport needs `-ldflags=-checklinkname=0` passed to `gomobile bind` (see build_android_aar.sh) or Go 1.23+'s linker rejects its //go:linkname hook.

type Callback interface {
	OnStatus(status string) // "connecting" | "connected" | "error:<message>" | "stopped"
	OnStats(bytesSent int64, bytesReceived int64)
	// OnLogEvent is what surfaces silent background reconnects that OnStatus's one-time "connected" snapshot misses; code/detail are transport.Event* constants.
	OnLogEvent(code string, detail string)
	OnRawLog(line string)
}

// Protector exempts a raw socket from the Android VPN's own tunnel; without it every transport connection gets captured by the tunnel it's meant to carry, deadlocking it. May be nil outside an Android VpnService.
type Protector interface {
	Protect(fd int) bool
}

// Config's doc_url always comes from an imported deep link or pasted by hand - a prior live-resolve "key" mode was removed since that request had no disguise and was trivial to block.
type Config struct {
	Mode string `json:"mode"` // must be "manual" - see buildTransport

	Transport string `json:"transport"` // "yandex" (default), "volga", "max", "boards", "mailru", "mts", "telemost", "cupsonline", "avito", or "yandex_multistream"
	DocURL    string `json:"doc_url"`   // yandex, volga
	MaxToken  string `json:"max_token"` // max: your MAX account's own auth token
	MaxUID    int64  `json:"max_uid"`   // max: the contact's user ID to place the call to

	DocURLs []string `json:"doc_urls,omitempty"`

	KeyToken    string `json:"key_token,omitempty"`
	DionGuests  int    `json:"dion_guests,omitempty"`
	OKAuthToken string `json:"ok_auth_token,omitempty"`
	OKCookies   string `json:"ok_cookies,omitempty"`

	// ScriptsDir holds the dynamic transport packages; empty means the built-in transports only.
	ScriptsDir   string `json:"scripts_dir,omitempty"`
	AvitoCookies string `json:"avito_cookies,omitempty"`
	ScriptID     string `json:"script_id,omitempty"`
	// GuestTokens carries the profile's own guest session (userToken|callToken) for
	// dynamic script transports; it reaches the script as the "tokens" param.
	GuestTokens string `json:"tokens,omitempty"`
	// SessionJar is the same material under the name the app sends since the jar-based flow.
	SessionJar string `json:"session,omitempty"`

	E2EEncryption bool `json:"e2e_encryption,omitempty"`

	MTU         int    `json:"mtu"`
	DNSUpstream string `json:"dns_upstream"`

	SiteSplitMode  string   `json:"site_split_mode,omitempty"`
	SiteSplitSites []string `json:"site_split_sites,omitempty"`

	// ForceBootstrapDNS overrides the fixed public resolvers used to resolve the transport's own hostnames before the tunnel exists; unrelated to the tunneled DNSUpstream.
	ForceBootstrapDNS string `json:"force_bootstrap_dns,omitempty"`

	VerboseLogging bool `json:"verbose_logging,omitempty"`
}

type session struct {
	trans     transport.Transport
	tun       *nodetunnel.TCPTunnel
	gw        *gateway.Server
	tunFile   *os.File
	stopStats chan struct{}
}

var (
	mu      sync.Mutex
	current *session
)

type socks5Session struct {
	trans  transport.Transport
	tun    *nodetunnel.TCPTunnel
	server *socks5.SOCKS5Server
}

var (
	socksMu      sync.Mutex
	currentSocks *socks5Session
)

func StartTunnel(tunFd int, configJSON string, protector Protector, cb Callback) error {
	mu.Lock()
	defer mu.Unlock()
	socksMu.Lock()
	running := currentSocks != nil
	socksMu.Unlock()
	if current != nil {
		return fmt.Errorf("a tunnel is already running; call StopTunnel first")
	}
	if running {
		return fmt.Errorf("a SOCKS5 proxy is already running; call StopSocks5Proxy first")
	}

	var cfg Config
	if err := json.Unmarshal([]byte(configJSON), &cfg); err != nil {
		return fail(cb, fmt.Errorf("parse config: %w", err))
	}

	utils.SetVerbose(cfg.VerboseLogging)
	if cfg.VerboseLogging {
		utils.SetLogSink(func(line string) {
			if cb != nil {
				cb.OnRawLog(line)
			}
		})
	} else {
		utils.SetLogSink(nil)
	}

	if protector != nil {
		transport.SetProtector(protector.Protect)
		net.DefaultResolver = transport.ProtectedResolver()
		if cfg.ForceBootstrapDNS != "" {
			transport.SetBootstrapDNSServers([]string{cfg.ForceBootstrapDNS})
		}
	}

	notify(cb, "connecting")

	transportConfig := transport.DefaultConfig()
	trans, err := buildTransport(cfg, transportConfig)
	if err != nil {
		return fail(cb, err)
	}
	transport.SetEventCallback(trans, func(code, detail string) {
		if cb != nil {
			cb.OnLogEvent(code, detail)
		}
	})

	if err := trans.Start(); err != nil {
		return fail(cb, fmt.Errorf("start transport: %w", err))
	}

	tun := nodetunnel.NewTCPTunnel(trans, false)
	tun.TuneFor(cfg.Transport)
	if cfg.MTU > 0 {
		tun.SetMTU(uint32(cfg.MTU))
	}

	tunFile := os.NewFile(uintptr(tunFd), "tun")
	if tunFile == nil {
		trans.Stop()
		tun.Close()
		return fail(cb, fmt.Errorf("invalid tun file descriptor: %d", tunFd))
	}

	gw := gateway.NewServerWithPolicy(tun, cfg.DNSUpstream, sitePolicy(cfg))
	if cfg.MTU > 0 {
		gw.SetMTU(uint32(cfg.MTU))
	}
	if err := gw.Start(tunFile, tunFile); err != nil {
		trans.Stop()
		tun.Close()
		tunFile.Close()
		return fail(cb, fmt.Errorf("start gateway: %w", err))
	}

	s := &session{trans: trans, tun: tun, gw: gw, tunFile: tunFile, stopStats: make(chan struct{})}
	current = s

	go pumpStats(s, cb)
	notify(cb, "connected")
	return nil
}

// NetworkChanged lets the caller trigger an immediate retry instead of waiting for a read/write timeout to notice a dead network - a safe no-op when nothing is running.
func NetworkChanged() {
	mu.Lock()
	s := current
	mu.Unlock()
	if s != nil {
		transport.ForceReconnect(s.trans)
	}
}

type cookieProvider interface {
	ProvideCookies(cookieStr string)
}

func ProvideCaptchaCookies(cookieStr string) error {
	mu.Lock()
	s := current
	mu.Unlock()
	if s != nil {
		cp, ok := s.trans.(cookieProvider)
		if !ok {
			return fmt.Errorf("active transport does not support captcha cookies")
		}
		cp.ProvideCookies(cookieStr)
		return nil
	}

	socksMu.Lock()
	ss := currentSocks
	socksMu.Unlock()
	if ss != nil {
		cp, ok := ss.trans.(cookieProvider)
		if !ok {
			return fmt.Errorf("active transport does not support captcha cookies")
		}
		cp.ProvideCookies(cookieStr)
		return nil
	}

	return fmt.Errorf("no tunnel or proxy is running")
}

const transportStopBudget = 5 * time.Second

func stopTransportBounded(trans transport.Transport, timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		_ = trans.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
	}
}

func StopTunnel() error {
	mu.Lock()
	s := current
	current = nil
	mu.Unlock()

	transport.SetProtector(nil)
	transport.SetBootstrapDNSServers(nil)
	net.DefaultResolver = originalResolver
	utils.SetLogSink(nil)

	if s == nil {
		return nil
	}

	close(s.stopStats)
	s.gw.Close()      // marks it closed and destroys its gvisor stack
	s.tunFile.Close() // unblocks the gateway's tun read loop
	stopTransportBounded(s.trans, transportStopBudget)
	s.tun.Close()
	return nil
}

// StartSocks5Proxy relays only what's explicitly pointed at listenAddr, so unlike StartTunnel it needs no VPN permission or Protector.
func StartSocks5Proxy(configJSON string, listenAddr string, cb Callback) error {
	socksMu.Lock()
	defer socksMu.Unlock()
	mu.Lock()
	running := current != nil
	mu.Unlock()
	if currentSocks != nil {
		return fmt.Errorf("a SOCKS5 proxy is already running; call StopSocks5Proxy first")
	}
	if running {
		return fmt.Errorf("a tunnel is already running; call StopTunnel first")
	}

	var cfg Config
	if err := json.Unmarshal([]byte(configJSON), &cfg); err != nil {
		return fail(cb, fmt.Errorf("parse config: %w", err))
	}

	utils.SetVerbose(cfg.VerboseLogging)
	if cfg.VerboseLogging {
		utils.SetLogSink(func(line string) {
			if cb != nil {
				cb.OnRawLog(line)
			}
		})
	} else {
		utils.SetLogSink(nil)
	}

	notify(cb, "connecting")

	transportConfig := transport.DefaultConfig()
	trans, err := buildTransport(cfg, transportConfig)
	if err != nil {
		return fail(cb, err)
	}
	transport.SetEventCallback(trans, func(code, detail string) {
		if cb != nil {
			cb.OnLogEvent(code, detail)
		}
	})

	if err := trans.Start(); err != nil {
		return fail(cb, fmt.Errorf("start transport: %w", err))
	}

	tun := nodetunnel.NewTCPTunnel(trans, false)
	tun.TuneFor(cfg.Transport)
	if cfg.MTU > 0 {
		tun.SetMTU(uint32(cfg.MTU))
	}
	server := socks5.NewSOCKS5Server(listenAddr, tun)

	s := &socks5Session{trans: trans, tun: tun, server: server}
	currentSocks = s

	go func() {
		if err := server.Start(); err != nil {
			utils.Debugf("[SOCKS5] server stopped: %v", err)
		}
	}()

	notify(cb, "connected")
	return nil
}

func StopSocks5Proxy() error {
	socksMu.Lock()
	s := currentSocks
	currentSocks = nil
	socksMu.Unlock()

	utils.SetLogSink(nil)

	if s == nil {
		return nil
	}

	s.server.Stop()
	stopTransportBounded(s.trans, transportStopBudget)
	s.tun.Close()
	return nil
}

func buildTransport(cfg Config, transportConfig transport.TransportConfig) (transport.Transport, error) {
	if cfg.Mode != "manual" {
		return nil, fmt.Errorf(`config.mode must be "manual", got %q`, cfg.Mode)
	}

	t := cfg.Transport
	if t == "" {
		t = "yandex"
	}
	switch t {
	case "yandex":
		if cfg.DocURL == "" {
			return nil, fmt.Errorf("doc_url is required")
		}
		yd := yandex.NewYandexDocsTransport(cfg.DocURL, transportConfig)
		yd.SetCaptchaSolveMode(yandex.CaptchaSolveModeExternal)
		return wrapYandex(yd, cfg, -1), nil
	case "volga":
		if cfg.DocURL == "" {
			return nil, fmt.Errorf("doc_url is required")
		}
		return wrapGeneric(yandex.NewYandexVolgaTransport(cfg.DocURL, transportConfig), cfg), nil
	case "max":
		if cfg.MaxToken == "" || cfg.MaxUID == 0 {
			return nil, fmt.Errorf("the max transport requires max_token and max_uid")
		}
		return wrapGeneric(oneme.NewOneMeTransport(false, cfg.MaxToken, cfg.MaxUID, transportConfig), cfg), nil
	case "boards":
		if cfg.DocURL == "" {
			return nil, fmt.Errorf("doc_url is required")
		}
		boards := yandex.NewBoardsTransport(cfg.DocURL, transportConfig)
		boards.SetCaptchaSolveMode(yandex.CaptchaSolveModeExternal)
		return wrapBoardsBatched(boards, cfg), nil
	case "mailru":
		if cfg.DocURL == "" {
			return nil, fmt.Errorf("doc_url is required")
		}
		return withOverlay(cfg, "mailru", func() transport.Transport {
			return mailru.NewMailruDocsTransport(cfg.DocURL, transportConfig)
		}, func(inner transport.Transport) transport.Transport { return wrapGeneric(inner, cfg) }), nil
	case "mts":
		if cfg.DocURL == "" {
			return nil, fmt.Errorf("doc_url is required")
		}
		return wrapGeneric(mts.NewTransport(cfg.DocURL, transportConfig), cfg), nil
	case "bitrix", "pruffme":
		if cfg.DocURL == "" {
			return nil, fmt.Errorf("doc_url is required")
		}
		return packageOnlyTransport(cfg, t)
	case "cupsonline":
		if cfg.DocURL == "" {
			return nil, fmt.Errorf("doc_url is required")
		}
		return withOverlay(cfg, "cupsonline", func() transport.Transport {
			return cupsonline.NewCupsonlineTransport(cfg.DocURL, transportConfig, true)
		}, func(inner transport.Transport) transport.Transport { return wrapBatched(inner, cfg) }), nil
	case "script":
		if cfg.ScriptID == "dion" {
			if cfg.E2EEncryption || strings.TrimSpace(cfg.DocURL) == "" {
				return nil, fmt.Errorf("dion requires a room link and does not support e2e_encryption")
			}
			ov, _, err := dionGuestOverlay(cfg)
			if err != nil {
				return nil, err
			}
			if ov == nil {
				return nil, fmt.Errorf("the dion transport is not installed: refresh the transport catalog in the settings")
			}
			return transport.NewBatchedTransport(ov), nil
		}
		st, err := openPackage(cfg, cfg.ScriptID)
		if err != nil {
			return nil, err
		}
		return wrapGeneric(st, cfg), nil
	case "avito":
		if cfg.DocURL == "" {
			return nil, fmt.Errorf("doc_url is required")
		}
		return transport.NewStripedRoom(avito.NewAvitoTransport(cfg.DocURL, transportConfig, cfg.AvitoCookies, true)), nil
	case "ktalk", "dion":
		if cfg.E2EEncryption {
			return nil, fmt.Errorf("%s does not support e2e_encryption", t)
		}
		if t == "dion" {
			room := strings.TrimSpace(cfg.DocURL)
			if room == "" {
				return nil, fmt.Errorf("dion: doc_url is required")
			}
			cfg.DocURL = room
			params := map[string]interface{}{"guests": cfg.DionGuests}
			if _, err := dion.OptionsFromParams(params); err != nil {
				return nil, err
			}
			ov, version, err := dionGuestOverlay(cfg)
			if err != nil {
				return nil, err
			}
			if ov == nil {
				inner, err := dion.NewClientTransport(room, transportConfig, params, false)
				if err != nil {
					return nil, err
				}
				return transport.NewBatchedTransport(inner), nil
			}
			utils.Infof("[SCRIPTS] dion %s is used instead of the built-in transport", version)
			return transport.NewFallbackTransport(transport.NewBatchedTransport(ov), func() transport.Transport {
				inner, err := dion.NewClientTransport(room, transportConfig, params, false)
				if err != nil {
					return &dionStartErrorTransport{err: err}
				}
				return transport.NewBatchedTransport(inner)
			}, overlayConnectIn, func(builtinConnected bool) {
				if builtinConnected {
					recordOverlayFailure(cfg.ScriptsDir, "dion", version)
				}
			}), nil
		}
		return registry.NewBatchedConference(t, cfg.DocURL, registry.Options{Base: transportConfig})
	case "telemost":
		if cfg.DocURL == "" {
			return nil, fmt.Errorf("doc_url is required")
		}
		return yandex.NewTelemostBatched(cfg.DocURL, false, transportConfig), nil
	case "ok":
		relay := okRelayFromURL(cfg.DocURL)
		if relay == "" {
			return nil, fmt.Errorf("ok: doc_url must carry #relay=host:port")
		}
		if cfg.KeyToken == "" {
			return nil, fmt.Errorf("ok: the key token is required as the relay secret")
		}
		auth := cfg.OKAuthToken
		cookies := cfg.OKCookies
		if auth != "" && cookies == "" && strings.ContainsAny(auth, "=;") {
			cookies, auth = auth, ""
		}
		return okrelay.NewClientWithAuth(cfg.DocURL, relay, cfg.KeyToken, auth, cookies, transportConfig), nil
	case "yandex_multistream":
		if len(cfg.DocURLs) < 2 {
			return nil, fmt.Errorf("yandex_multistream requires at least 2 doc_urls")
		}
		streams := make([]transport.Transport, len(cfg.DocURLs))
		for i, url := range cfg.DocURLs {
			yd := yandex.NewYandexDocsTransport(url, transportConfig)
			yd.SetCaptchaSolveMode(yandex.CaptchaSolveModeExternal)
			streams[i] = wrapYandex(yd, cfg, i)
		}
		return transport.NewMultiStreamTransport(streams), nil
	default:
		return packageOnlyTransport(cfg, t)
	}
}

func okRelayFromURL(raw string) string {
	const marker = "#relay="
	i := strings.Index(raw, marker)
	if i < 0 {
		return ""
	}
	v := raw[i+len(marker):]
	if j := strings.IndexByte(v, '&'); j >= 0 {
		v = v[:j]
	}
	return strings.TrimSpace(v)
}

// wrapYandex: yd manages its own compression/encryption internally (see EnableSelfCompression/EnableEncryptedSelfCompression) rather than being wrapped externally - never worse, and better once the peer proves it too.
func wrapYandex(yd *yandex.YandexDocsTransport, cfg Config, streamIdx int) transport.Transport {
	if !cfg.E2EEncryption || cfg.KeyToken == "" {
		yd.EnableSelfCompression()
		return yd
	}
	if streamIdx >= 0 {
		yd.EnableEncryptedSelfCompressionForStream(cfg.KeyToken, false, streamIdx)
	} else {
		yd.EnableEncryptedSelfCompression(cfg.KeyToken, false)
	}
	return yd
}

func wrapGeneric(inner transport.Transport, cfg Config) transport.Transport {
	if cfg.E2EEncryption && cfg.KeyToken != "" {
		inner = transport.NewTokenEncryptedTransport(inner, cfg.KeyToken, false)
	}
	return transport.NewCompressedTransport(inner)
}

func wrapBoardsBatched(inner transport.Transport, cfg Config) transport.Transport {
	if cfg.E2EEncryption && cfg.KeyToken != "" {
		inner = transport.NewTokenEncryptedTransport(inner, cfg.KeyToken, false)
	}
	return yandex.NewBoardsBatched(inner)
}

func wrapBatched(inner transport.Transport, cfg Config) transport.Transport {
	if cfg.E2EEncryption && cfg.KeyToken != "" {
		inner = transport.NewTokenEncryptedTransport(inner, cfg.KeyToken, false)
	}
	return transport.NewBatchedTransport(inner)
}

func sitePolicy(cfg Config) *gateway.SitePolicy {
	return gateway.NewSitePolicy(gateway.ParseSiteSplitMode(cfg.SiteSplitMode), cfg.SiteSplitSites)
}

func pumpStats(s *session, cb Callback) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopStats:
			return
		case <-ticker.C:
			stats := s.trans.Stats()
			if cb != nil {
				cb.OnStats(int64(stats.BytesSent), int64(stats.BytesReceived))
			}
		}
	}
}

func notify(cb Callback, status string) {
	if cb != nil {
		cb.OnStatus(status)
	}
}

type dionStartErrorTransport struct{ err error }

func (e *dionStartErrorTransport) Start() error                    { return e.err }
func (e *dionStartErrorTransport) Stop() error                     { return nil }
func (e *dionStartErrorTransport) Send([]byte) error               { return e.err }
func (e *dionStartErrorTransport) Receive(func([]byte))            {}
func (e *dionStartErrorTransport) IsConnected() bool               { return false }
func (e *dionStartErrorTransport) Stats() transport.TransportStats { return transport.TransportStats{} }

func fail(cb Callback, err error) error {
	notify(cb, "error:"+err.Error())
	return err
}
