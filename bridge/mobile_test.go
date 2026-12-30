package mobile

import (
	"strings"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

func TestBuildTransportManualRequiresTransport(t *testing.T) {
	if _, err := buildTransport(Config{Mode: "manual", DocURL: "https://example.test/x"}, transport.DefaultConfig()); err == nil || !strings.Contains(err.Error(), "transport is required") {
		t.Fatalf("expected transport is required, got %v", err)
	}
}

func TestBuildTransportManualRemovedTransports(t *testing.T) {
	for _, typ := range []string{"yandex", "vyandex", "volga", "max", "boards", "yandex_multistream", "oneme", "direct"} {
		if _, err := buildTransport(Config{Mode: "manual", Transport: typ, DocURL: "https://example.test/x"}, transport.DefaultConfig()); err == nil {
			t.Errorf("%s must be rejected", typ)
		}
	}
}

func TestBuildTransportManualMailru(t *testing.T) {
	trans, err := buildTransport(Config{Mode: "manual", Transport: "mailru", DocURL: "https://cloud.mail.ru/public/AbCd/EfGh"}, transport.DefaultConfig())
	if err != nil {
		t.Fatalf("buildTransport: %v", err)
	}
	if _, ok := trans.(*transport.CompressedTransport); !ok {
		t.Errorf("got %T, want *transport.CompressedTransport", trans)
	}
}

func TestBuildTransportManualMailruMissingDocURL(t *testing.T) {
	if _, err := buildTransport(Config{Mode: "manual", Transport: "mailru"}, transport.DefaultConfig()); err == nil {
		t.Fatalf("expected an error when doc_url is missing")
	}
}

func TestBuildTransportUnsupportedTransport(t *testing.T) {
	if _, err := buildTransport(Config{Mode: "manual", Transport: "carrier-pigeon", DocURL: "https://x"}, transport.DefaultConfig()); err == nil {
		t.Fatalf("expected an error for an unsupported transport")
	}
}

func TestBuildTransportUnknownMode(t *testing.T) {
	if _, err := buildTransport(Config{Mode: "telepathy"}, transport.DefaultConfig()); err == nil {
		t.Fatalf("expected an error for an unknown mode")
	}
}

func TestBuildTransportRejectsRemovedKeyMode(t *testing.T) {
	if _, err := buildTransport(Config{Mode: "key", DocURL: "https://x"}, transport.DefaultConfig()); err == nil {
		t.Fatalf(`expected an error for the removed "key" mode`)
	}
}

func TestStartSocks5ProxyLifecycleAndMutualExclusion(t *testing.T) {
	cfg := `{"mode":"manual","transport":"mailru","doc_url":"http://127.0.0.1:1"}`

	if err := StartSocks5Proxy(cfg, "127.0.0.1:0", nil); err != nil {
		t.Fatalf("StartSocks5Proxy: %v", err)
	}
	defer StopSocks5Proxy()

	if err := StartSocks5Proxy(cfg, "127.0.0.1:0", nil); err == nil {
		t.Fatal("expected an error starting a second SOCKS5 proxy while one is already running")
	}
	if err := StartTunnel(0, cfg, nil, nil); err == nil {
		t.Fatal("expected an error starting a tunnel while a SOCKS5 proxy is running")
	}

	if err := StopSocks5Proxy(); err != nil {
		t.Fatalf("StopSocks5Proxy: %v", err)
	}
	if err := StopSocks5Proxy(); err != nil {
		t.Fatalf("a second StopSocks5Proxy should be a harmless no-op, got: %v", err)
	}
}
