package registry

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/dion"
	"github.com/p1neappleXpress/OpenFlux/transport/script"
)

func TestDionGuestRegistryOldAndMulti(t *testing.T) {
	t.Setenv("OPENFLUX_DION_MODULE", "")
	base := transport.DefaultConfig()
	url := "https://dion.vc/event/test"

	old, err := New("dion", url, nil, Options{Base: base})
	if err != nil {
		t.Fatalf("old dion: %v", err)
	}
	if _, ok := old.(*dion.Transport); !ok {
		t.Fatalf("old dion type=%T, want *dion.Transport", old)
	}
	oldExit, err := New("dion", url, nil, Options{Base: base, IsExit: true})
	if err != nil {
		t.Fatalf("old exit dion: %v", err)
	}
	if _, ok := oldExit.(*dion.Transport); !ok {
		t.Fatalf("old exit type=%T, want *dion.Transport", oldExit)
	}
	for _, guests := range []int{2, 4} {
		tr, err := New("dion", url, map[string]interface{}{"guests": guests}, Options{Base: base})
		if err != nil {
			t.Fatalf("guest multi %d: %v", guests, err)
		}
		mt, ok := tr.(*dion.MultiTransport)
		if !ok {
			t.Fatalf("guest multi %d type=%T, want *dion.MultiTransport", guests, tr)
		}
		if !mt.ReliableIngress() || len(mt.Lanes()) != guests || mt.LaneCount() != guests {
			t.Fatalf("guest multi %d reliable=%v lanes=%d/%d", guests, mt.ReliableIngress(), len(mt.Lanes()), mt.LaneCount())
		}
	}
	for _, params := range []map[string]interface{}{
		{"mode": "turn"},
		{"turn_source": "control"},
		{"guests": 2, "control_url": "http://127.0.0.1:1"},
		{"guests": 5},
	} {
		if _, err := New("dion", url, params, Options{Base: base}); err == nil {
			t.Fatalf("invalid/turn params accepted: %v", params)
		}
	}
	oldBatched, err := NewBatchedConferenceWithParams("dion", url, nil, Options{Base: base})
	if err != nil {
		t.Fatalf("old batched conference: %v", err)
	}
	if bt, ok := oldBatched.(*transport.BatchedTransport); !ok {
		t.Fatalf("old batched type=%T", oldBatched)
	} else if _, ok := bt.Transport.(*dion.Transport); !ok {
		t.Fatalf("old batched inner=%T, want *dion.Transport", bt.Transport)
	}
	multiBatched, err := NewBatchedConferenceWithParams("dion", url, map[string]interface{}{"guests": 4}, Options{Base: base})
	if err != nil {
		t.Fatalf("multi batched conference: %v", err)
	}
	if bt, ok := multiBatched.(*transport.BatchedTransport); !ok {
		t.Fatalf("multi batched type=%T", multiBatched)
	} else if mt, ok := bt.Transport.(*dion.MultiTransport); !ok || !mt.ReliableIngress() || mt.LaneCount() != 4 {
		t.Fatalf("multi batched inner=%T reliable/lane mismatch", bt.Transport)
	}
}

func TestDionGuestRegistryScriptLanes(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("keygen: %v", err)
	}
	src, err := os.ReadFile(filepath.Join("..", "..", "..", "openflux-transports", "dion", "src", "dion.js"))
	if err != nil {
		t.Fatalf("read candidate dion.js: %v", err)
	}
	pkg := filepath.Join(t.TempDir(), "dion.flux")
	if err := script.WritePackage(pkg, script.PackageManifest{ID: "dion", Name: "DION", Version: "1.1.1", Wire: 2, API: 2}, src, nil, priv, true); err != nil {
		t.Fatalf("package: %v", err)
	}
	t.Setenv("OPENFLUX_DION_MODULE", pkg)
	t.Setenv("OPENFLUX_DION_PUBKEY", hex.EncodeToString(pub))
	base := transport.DefaultConfig()
	url := "https://dion.vc/event/test"

	old, err := New("dion", url, nil, Options{Base: base})
	if err != nil {
		t.Fatalf("old script dion: %v", err)
	}
	if _, ok := old.(*script.ScriptTransport); !ok {
		t.Fatalf("old script type=%T, want *script.ScriptTransport", old)
	}
	for _, guests := range []int{2, 4} {
		tr, err := New("dion", url, map[string]interface{}{"guests": guests}, Options{Base: base})
		if err != nil {
			t.Fatalf("script multi %d: %v", guests, err)
		}
		stripe, ok := tr.(*transport.StripedTransport)
		if !ok {
			t.Fatalf("script multi %d type=%T, want *transport.StripedTransport", guests, tr)
		}
		if !stripe.ReliableIngress() || stripe.LaneCount() != guests {
			t.Fatalf("script multi %d reliable=%v lanes=%d/%d", guests, stripe.ReliableIngress(), stripe.LaneCount(), guests)
		}
	}
	if _, err := New("dion", url, map[string]interface{}{"mode": "turn", "guests": 2}, Options{Base: base}); err == nil {
		t.Fatal("script turn mode must be rejected in guest-only release")
	}
}
