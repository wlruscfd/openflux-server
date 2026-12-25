package dion

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/script"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

func TestLiveModuleClientToLocalExit(t *testing.T) {
	source := os.Getenv("OPENFLUX_TEST_DION_JS")
	if source == "" {
		t.Skip("set OPENFLUX_TEST_DION_JS to the module source")
	}
	eventURL := os.Getenv("DION_LIVE_EVENT")
	if eventURL == "" {
		t.Skip("DION_LIVE_EVENT is not set")
	}
	utils.EnableDebug()
	src, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	exit := NewTransport(eventURL, transport.DefaultConfig(), true)
	exitGot := make(chan []byte, 8)
	exit.Receive(func(p []byte) { exitGot <- bytes.Clone(p) })
	if err := exit.Start(); err != nil {
		t.Fatal(err)
	}
	defer exit.Stop()
	tag := ""
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) && tag == "" {
		if s := exit.session.Load(); s != nil {
			tag = s.tag
		}
		time.Sleep(50 * time.Millisecond)
	}
	if tag == "" {
		t.Fatal("local exit session did not start")
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pkg := filepath.Join(t.TempDir(), "dion.flux")
	filter := fmt.Sprintf("\nvar __ofxExitTag = %q;\nvar __ofxOrigSignal = handleSignal;\nhandleSignal = async function (s, sig) { if (sig && sig.k === 'offer' && sig.t !== __ofxExitTag) return; return __ofxOrigSignal(s, sig); };\n", tag)
	if err := script.WritePackage(pkg, script.PackageManifest{ID: "dion", Name: "DION", Version: "1.0.0", Wire: 2, API: 2}, append(bytes.Clone(src), []byte(filter)...), nil, priv, true); err != nil {
		t.Fatal(err)
	}
	js, err := script.New("dion", pkg, pub, eventURL, map[string]any{}, transport.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	jsGot := make(chan []byte, 8)
	js.Receive(func(p []byte) { jsGot <- bytes.Clone(p) })
	if err := js.Start(); err != nil {
		t.Fatal(err)
	}
	defer js.Stop()

	deadline = time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) && (!js.IsConnected() || !exit.IsConnected()) {
		time.Sleep(100 * time.Millisecond)
	}
	if !js.IsConnected() || !exit.IsConnected() {
		state, msg := js.LastState()
		t.Fatalf("not connected: js=%v localExit=%v state=%s msg=%s", js.IsConnected(), exit.IsConnected(), state, msg)
	}
	toExit := []byte("live-js-module-to-exit")
	if err := js.Send(toExit); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-exitGot:
		if !bytes.Equal(got, toExit) {
			t.Fatal("exit payload mismatch")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("exit did not receive payload")
	}
	toJS := []byte("live-exit-to-js-module")
	if err := exit.Send(toJS); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-jsGot:
		if !bytes.Equal(got, toJS) {
			t.Fatal("JS payload mismatch")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("JS did not receive payload")
	}
}
