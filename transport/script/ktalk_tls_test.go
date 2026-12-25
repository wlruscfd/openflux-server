package script

import (
	"crypto/tls"
	"net/http"
	"testing"
)

func TestKtalkScriptUsesScopedTLSConfig(t *testing.T) {
	for _, tt := range []struct {
		name string
		tr   *ScriptTransport
		want bool
	}{
		{name: "name ktalk", tr: &ScriptTransport{name: "ktalk"}, want: true},
		{name: "package ktalk", tr: &ScriptTransport{name: "custom", pkg: &Package{Manifest: PackageManifest{ID: "ktalk"}}}, want: true},
		{name: "other script", tr: &ScriptTransport{name: "bitrix", pkg: &Package{Manifest: PackageManifest{ID: "bitrix"}}}, want: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client, noRedirect := tt.tr.buildHTTPClients(nil)
			for _, c := range []*http.Client{client, noRedirect} {
				tr, ok := c.Transport.(*http.Transport)
				if !ok {
					t.Fatal("unexpected transport type")
				}
				if tr.DialContext == nil {
					t.Fatal("hook-aware DialContext must be preserved")
				}
				if tt.want {
					if tr.TLSClientConfig == nil {
						t.Fatal("ktalk HTTP client must set TLS config")
					}
					assertScopedTLS(t, tr.TLSClientConfig)
				} else if tr.TLSClientConfig != nil {
					t.Fatal("non-ktalk script must keep the system TLS config")
				}
			}
			dialer := tt.tr.websocketDialer()
			if dialer.NetDialContext == nil {
				t.Fatal("hook-aware NetDialContext must be preserved")
			}
			if tt.want {
				if dialer.TLSClientConfig == nil {
					t.Fatal("ktalk WebSocket dialer must set TLS config")
				}
				assertScopedTLS(t, dialer.TLSClientConfig)
			} else if dialer.TLSClientConfig != nil {
				t.Fatal("non-ktalk script must keep the system TLS config")
			}
		})
	}
}

func assertScopedTLS(t *testing.T, cfg *tls.Config) {
	t.Helper()
	if cfg.InsecureSkipVerify {
		t.Fatal("InsecureSkipVerify must be false")
	}
	if cfg.RootCAs == nil {
		t.Fatal("RootCAs must be set")
	}
	if cfg.VerifyConnection == nil {
		t.Fatal("VerifyConnection must anchor the cross certificate in system roots")
	}
}
