package mobile

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

func TestDionModuleSelection(t *testing.T) {
	dir := t.TempDir()
	path := os.Getenv("OPENFLUX_TEST_DION_PACKAGE")
	if path == "" {
		t.Skip("set OPENFLUX_TEST_DION_PACKAGE and OPENFLUX_TEST_DION_PUBKEY")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	key := os.Getenv("OPENFLUX_TEST_DION_PUBKEY")
	if TransportsSeedDion(dir, data, strings.Repeat("00", 32)) || !TransportsSeedDion(dir, data, key) {
		t.Fatal("package signature check failed")
	}
	cfg := Config{Mode: "manual", Transport: "dion", DocURL: "test", ScriptsDir: dir}
	build := func() transport.Transport {
		tr, err := buildTransport(cfg, transport.DefaultConfig())
		if err != nil {
			t.Fatal(err)
		}
		return tr
	}
	if _, ok := build().(*transport.FallbackTransport); !ok {
		t.Fatal("installed module not selected")
	}
	TransportsSetEnabled(dir, "dion", false)
	if _, ok := build().(*transport.BatchedTransport); !ok {
		t.Fatal("disabled module did not select native transport")
	}
	TransportsSetEnabled(dir, "dion", true)
	cfg.Transport, cfg.ScriptID = "script", "dion"
	if _, ok := build().(*transport.BatchedTransport); !ok {
		t.Fatal("explicit script uses wrong codec")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/update.json", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, filepath.Join(filepath.Dir(path), "update.json"))
	})
	mux.HandleFunc("/"+filepath.Base(path), func(w http.ResponseWriter, r *http.Request) {
		w.Write(data)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	index := srv.URL + "/update.json"
	if got := result(t, TransportsAddCustom(dir, index, key, "stable")); got["status"] != "installed" {
		t.Fatal(got)
	}
	if source, ok := readSource(dir, "dion"); !ok || len(source.Update) != 1 || source.Update[0] != index {
		t.Fatal("update source not saved")
	}
}

func TestConferenceProfiles(t *testing.T) {
	for name, room := range map[string]string{"ktalk": "https://example.ktalk.ru/test", "dion": "https://dion.vc/event/test"} {
		t.Run(name, func(t *testing.T) {
			cfg := Config{Mode: "manual", Transport: name, DocURL: room}
			tr, err := buildTransport(cfg, transport.DefaultConfig())
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := tr.(*transport.BatchedTransport); !ok {
				t.Fatalf("unexpected codec %T", tr)
			}
			cfg.E2EEncryption = true
			if _, err := buildTransport(cfg, transport.DefaultConfig()); err == nil {
				t.Fatal("accepted unsupported encryption")
			}
			cfg.E2EEncryption = false
			cfg.DocURL = " "
			if _, err := buildTransport(cfg, transport.DefaultConfig()); err == nil {
				t.Fatal("missing room accepted")
			}
		})
	}
}

func TestDionModuleRotation(t *testing.T) {
	previous := os.Getenv("OPENFLUX_TEST_DION_PREVIOUS")
	if previous == "" {
		t.Skip("set OPENFLUX_TEST_DION_PREVIOUS")
	}
	data, err := os.ReadFile(os.Getenv("OPENFLUX_TEST_DION_PACKAGE"))
	if err != nil {
		t.Fatal(err)
	}
	key := os.Getenv("OPENFLUX_TEST_DION_PUBKEY")
	old, err := os.ReadFile(previous)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path := packagePath(dir, "dion")
	if err := os.WriteFile(path, old, 0600); err != nil {
		t.Fatal(err)
	}
	meta := sourceMeta{Custom: true, Pubkey: legacyDionKey, Update: []string{"https://example.invalid/update.json"}}
	if writeSource(dir, "dion", meta) != nil || !TransportsSeedDion(dir, data, key) || !isLegacyDion(path) {
		t.Fatal("overrode custom source")
	}
	meta.Update = nil
	TransportsSetEnabled(dir, "dion", false)
	if writeSource(dir, "dion", meta) != nil || !TransportsSeedDion(dir, data, key) || isLegacyDion(path) {
		t.Fatal("rotation failed")
	}
	if _, err := os.Stat(disabledPath(dir, "dion")); err != nil {
		t.Fatal("re-enabled module")
	}
	if _, ok := installedVersion(dir, "dion"); !ok {
		t.Fatal("new version unreadable")
	}
	TransportsRollback(dir, "dion")
	if !isLegacyDion(path) || !TransportsSeedDion(dir, data, key) || !isLegacyDion(path) {
		t.Fatal("rollback lost")
	}
}
