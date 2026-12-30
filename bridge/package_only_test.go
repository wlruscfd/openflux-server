package mobile

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/script"
)

func installCustomScriptPackage(t *testing.T, dir, id, version string, wire int) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, id+".flux")
	m := script.PackageManifest{ID: id, Name: id, Version: version, Author: "test", Description: "test", Wire: wire, API: 1}
	if err := script.WritePackage(path, m, []byte("var Transport = { info: function () { return { name: \""+id+"\", version: \""+version+"\" }; } };"), nil, priv, true); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(sourceMeta{Custom: true, Pubkey: hex.EncodeToString(pub)})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, id+".source.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestPackageOnlyTransportKeepsScriptTransportForWireTwoAndOne(t *testing.T) {
	for _, tc := range []struct {
		id      string
		version string
		wire    int
	}{
		{"pruffme", "1.3.2", 2},
		{"bitrix", "1.1.4", 1},
	} {
		t.Run(tc.id, func(t *testing.T) {
			dir := t.TempDir()
			installCustomScriptPackage(t, dir, tc.id, tc.version, tc.wire)
			tr, err := packageOnlyTransport(Config{ScriptsDir: dir, DocURL: "https://board.example/x"}, tc.id)
			if err != nil {
				t.Fatalf("packageOnlyTransport: %v", err)
			}
			st, ok := tr.(*script.ScriptTransport)
			if !ok {
				t.Fatalf("packageOnlyTransport returned %T, want *script.ScriptTransport", tr)
			}
			if st.Package().Manifest.Version != tc.version || st.Package().Manifest.EffectiveWire() != tc.wire {
				t.Fatalf("manifest = %+v", st.Package().Manifest)
			}
			if _, wrapped := tr.(*transport.BatchedTransport); wrapped {
				t.Fatal("wire package must not be wrapped in BatchedTransport")
			}
			if _, wrapped := tr.(*transport.CodecTransport); wrapped {
				t.Fatal("wire package must not be wrapped in CodecTransport")
			}
		})
	}
}
