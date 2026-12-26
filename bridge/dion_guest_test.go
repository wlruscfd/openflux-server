package mobile

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/dion"
	"github.com/p1neappleXpress/OpenFlux/transport/script"
)

func setupGuestDionPackage(t *testing.T) string {
	t.Helper()
	src, err := os.ReadFile(filepath.Join("..", "..", "openflux-transports", "dion", "src", "dion.js"))
	if err != nil {
		t.Fatalf("read candidate dion.js: %v", err)
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("keygen: %v", err)
	}
	dir := t.TempDir()
	pkg := filepath.Join(dir, "dion.flux")
	if err := script.WritePackage(pkg, script.PackageManifest{ID: "dion", Name: "DION", Version: "1.1.1", Wire: 2, API: 2}, src, nil, priv, true); err != nil {
		t.Fatalf("write package: %v", err)
	}
	if err := writeSource(dir, "dion", sourceMeta{Custom: true, Pubkey: hex.EncodeToString(pub)}); err != nil {
		t.Fatalf("write source: %v", err)
	}
	return dir
}

func TestDionGuestBridgeConfigAndNativeOld(t *testing.T) {
	raw := []byte(`{"mode":"manual","transport":"dion","doc_url":"https://dion.vc/event/test","dion_guests":4}`)
	var cfg Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if cfg.DionGuests != 4 {
		t.Fatalf("dion_guests=%d, want 4", cfg.DionGuests)
	}
	oldCfg := Config{Mode: "manual", Transport: "dion", DocURL: "https://dion.vc/event/test"}
	old, err := buildTransport(oldCfg, transport.DefaultConfig())
	if err != nil {
		t.Fatalf("old dion build: %v", err)
	}
	bt, ok := old.(*transport.BatchedTransport)
	if !ok {
		t.Fatalf("old dion type=%T, want *transport.BatchedTransport", old)
	}
	if _, ok := bt.Transport.(*dion.Transport); !ok {
		t.Fatalf("old dion inner=%T, want *dion.Transport", bt.Transport)
	}
	for _, guests := range []int{2, 4} {
		c := oldCfg
		c.DionGuests = guests
		tr, err := buildTransport(c, transport.DefaultConfig())
		if err != nil {
			t.Fatalf("native guest multi %d: %v", guests, err)
		}
		bt, ok := tr.(*transport.BatchedTransport)
		if !ok {
			t.Fatalf("native guest multi %d type=%T", guests, tr)
		}
		mt, ok := bt.Transport.(*dion.MultiTransport)
		if !ok || !mt.ReliableIngress() || len(mt.Lanes()) != guests {
			t.Fatalf("native guest multi %d inner=%T reliable/lanes mismatch", guests, bt.Transport)
		}
	}
	bad := oldCfg
	bad.DionGuests = 5
	if _, err := buildTransport(bad, transport.DefaultConfig()); err == nil {
		t.Fatal("guests=5 must be rejected")
	}
	if _, err := buildTransport(Config{Mode: "manual", Transport: "dion"}, transport.DefaultConfig()); err == nil {
		t.Fatal("old profile without doc_url must fail")
	}
	if _, err := buildTransport(Config{Mode: "manual", Transport: "dion", DocURL: "https://dion.vc/event/test", E2EEncryption: true}, transport.DefaultConfig()); err == nil {
		t.Fatal("dion with e2e_encryption must fail")
	}
}

func TestDionGuestBridgeInstalledOverlayAndOldMode(t *testing.T) {
	dir := setupGuestDionPackage(t)
	base := Config{Mode: "manual", Transport: "dion", DocURL: "https://dion.vc/event/test", ScriptsDir: dir}

	// guest/1 keeps the old single script transport (no stripe).
	ov, version, err := dionGuestOverlay(base)
	if err != nil {
		t.Fatalf("overlay guest1: %v", err)
	}
	if version != "1.1.1" {
		t.Fatalf("overlay version=%q, want 1.1.1", version)
	}
	if _, ok := ov.(*script.ScriptTransport); !ok {
		t.Fatalf("guest1 overlay=%T, want *script.ScriptTransport", ov)
	}
	oldBuild, err := buildTransport(base, transport.DefaultConfig())
	if err != nil {
		t.Fatalf("installed old profile build: %v", err)
	}
	if _, ok := oldBuild.(*transport.FallbackTransport); !ok {
		t.Fatalf("installed old profile=%T, want *transport.FallbackTransport", oldBuild)
	}

	for _, guests := range []int{2, 4} {
		cfg := base
		cfg.DionGuests = guests
		ov, version, err := dionGuestOverlay(cfg)
		if err != nil {
			t.Fatalf("overlay guests=%d: %v", guests, err)
		}
		if version != "1.1.1" {
			t.Fatalf("overlay guests=%d version=%q", guests, version)
		}
		stripe, ok := ov.(*transport.StripedTransport)
		if !ok {
			t.Fatalf("overlay guests=%d type=%T, want *transport.StripedTransport", guests, ov)
		}
		if !stripe.ReliableIngress() || stripe.LaneCount() != guests {
			t.Fatalf("overlay guests=%d reliable=%v lanes=%d/%d", guests, stripe.ReliableIngress(), stripe.LaneCount(), guests)
		}
		scriptCfg := cfg
		scriptCfg.Transport = "script"
		scriptCfg.ScriptID = "dion"
		tr, err := buildTransport(scriptCfg, transport.DefaultConfig())
		if err != nil {
			t.Fatalf("script path guests=%d: %v", guests, err)
		}
		bt, ok := tr.(*transport.BatchedTransport)
		if !ok {
			t.Fatalf("script path guests=%d type=%T", guests, tr)
		}
		inner, ok := bt.Transport.(*transport.StripedTransport)
		if !ok || !inner.ReliableIngress() || inner.LaneCount() != guests {
			t.Fatalf("script path guests=%d inner=%T reliable/lanes mismatch", guests, bt.Transport)
		}
		tr, err = buildTransport(cfg, transport.DefaultConfig())
		if err != nil {
			t.Fatalf("transport=dion guests=%d build: %v", guests, err)
		}
		if _, ok := tr.(*transport.FallbackTransport); !ok {
			t.Fatalf("transport=dion guests=%d type=%T, want *transport.FallbackTransport", guests, tr)
		}
	}
	// Explicit script path DION guest1: old single script inside Batched.
	scriptCfg := base
	scriptCfg.Transport = "script"
	scriptCfg.ScriptID = "dion"
	tr, err := buildTransport(scriptCfg, transport.DefaultConfig())
	if err != nil {
		t.Fatalf("script path guest1: %v", err)
	}
	bt, ok := tr.(*transport.BatchedTransport)
	if !ok {
		t.Fatalf("script path guest1 type=%T", tr)
	}
	if _, ok := bt.Transport.(*script.ScriptTransport); !ok {
		t.Fatalf("script path guest1 inner=%T, want *script.ScriptTransport", bt.Transport)
	}
	bad := base
	bad.DionGuests = 5
	if _, _, err := dionGuestOverlay(bad); err == nil {
		t.Fatal("guests=5 overlay must be rejected")
	}
}

func TestDionGuestShippedPackagesCompatibilityArtifacts(t *testing.T) {
	pubRaw, err := os.ReadFile(filepath.Join("..", "..", "app", "app", "src", "main", "assets", "transports", "dion.pub"))
	if err != nil {
		t.Fatalf("read dion.pub: %v", err)
	}
	pub, err := script.DecodePublicKeyHex(strings.TrimSpace(string(pubRaw)))
	if err != nil {
		t.Fatalf("decode pub: %v", err)
	}
	dir := filepath.Join("..", "..", "openflux-transports", "dion")
	for _, want := range []string{"1.0.9", "1.0.10", "1.1.1"} {
		path := filepath.Join(dir, "dion-"+want+".flux")
		pkg, err := script.LoadSignedPackage(path, pub)
		if err != nil {
			t.Fatalf("load %s: %v", want, err)
		}
		if pkg.Manifest.Version != want || !script.IsDionModule(pkg.Manifest) {
			t.Fatalf("package %s manifest=%+v", path, pkg.Manifest)
		}
		if want != "1.1.1" {
			legacy, err := script.New("dion", path, pub, "https://dion.vc/event/test", map[string]interface{}{"exit": false}, transport.DefaultConfig())
			if err != nil {
				t.Fatalf("open legacy %s: %v", want, err)
			}
			if legacy.Package() == nil || legacy.Package().Manifest.Version != want {
				t.Fatalf("legacy %s version mismatch", want)
			}
		}
	}
}
