package script

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

const bitrixCarrierHostScript = `
var Transport = {
  info: function () { return { name: "bitrix", version: "1.0.0" }; },
  open: function (cfg) {
    registerCarrierHost("https://entry.example.test/board/1");
    registerCarrierHost("flip-region.example.test");
    http.fetch({ url: "https://entry.example.test/board/1", method: "GET" }).catch(function () {});
    ws.open("wss://flip-region.example.test/api/v1/flip/ws?token=t", {}, {}).catch(function () {});
    http.fetch({ url: "https://other.example.test/", method: "GET" }).catch(function () {});
  },
  write: function (bytes) {},
  close: function () {},
};
`

func TestScriptTransportRegistersOwnCarrierHostsThroughDialHook(t *testing.T) {
	path, pub := mustSignedScript(t, bitrixCarrierHostScript)
	var mu sync.Mutex
	registered := map[string]bool{}
	dialed := map[string]bool{}
	transport.SetHostRegistrar(func(carrierType, host string) {
		mu.Lock()
		registered[carrierType+"|"+host] = true
		mu.Unlock()
	})
	transport.SetDialHook(func(ctx context.Context, network, address string, direct transport.DialFunc) (net.Conn, error) {
		mu.Lock()
		dialed[address] = true
		mu.Unlock()
		return nil, errors.New("dial intercepted by test")
	})
	t.Cleanup(func() {
		transport.SetDialHook(nil)
		transport.SetHostRegistrar(nil)
	})

	tr, err := New("bitrix", path, pub, "", nil, transport.DefaultConfig())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer tr.Stop()

	wantRegistered := []string{"bitrix|entry.example.test", "bitrix|flip-region.example.test"}
	wantDialed := []string{"entry.example.test:443", "flip-region.example.test:443", "other.example.test:443"}
	deadline := time.Now().Add(3 * time.Second)
	for {
		mu.Lock()
		gotReg, gotDial := len(registered), len(dialed)
		mu.Unlock()
		if gotReg == len(wantRegistered) && gotDial == len(wantDialed) {
			break
		}
		if time.Now().After(deadline) {
			mu.Lock()
			t.Fatalf("registered=%v dialed=%v", registered, dialed)
			mu.Unlock()
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, key := range wantRegistered {
		if !registered[key] {
			t.Fatalf("carrier host %s was not registered: %v", key, registered)
		}
	}
	for _, address := range wantDialed {
		if !dialed[address] {
			t.Fatalf("dial hook did not see %s: %v", address, dialed)
		}
	}
	if len(registered) != len(wantRegistered) {
		t.Fatalf("unexpected carrier hosts registered: %v", registered)
	}
	if registered["bitrix|other.example.test"] {
		t.Fatal("an undeclared host was registered as a carrier host")
	}
}

const legacyBitrixCarrierHostScript = `
var Transport = {
  info: function () { return { name: "bitrix", version: "1.1.1" }; },
  open: function (cfg) {
    http.fetch({ url: "https://entry.example.test/board/1", method: "GET" }).catch(function () {});
    ws.open("wss://flip-region.example.test/api/v1/flip/ws?token=t", {}, {}).catch(function () {});
  },
  write: function (bytes) {},
  close: function () {},
};
`

func TestLegacyBitrixScriptRegistersDialedHosts(t *testing.T) {
	path, pub := mustSignedScript(t, legacyBitrixCarrierHostScript)
	var mu sync.Mutex
	registered := map[string]bool{}
	dialed := map[string]bool{}
	transport.SetHostRegistrar(func(carrierType, host string) {
		mu.Lock()
		registered[carrierType+"|"+host] = true
		mu.Unlock()
	})
	transport.SetDialHook(func(ctx context.Context, network, address string, direct transport.DialFunc) (net.Conn, error) {
		mu.Lock()
		dialed[address] = true
		mu.Unlock()
		return nil, errors.New("dial intercepted by test")
	})
	t.Cleanup(func() {
		transport.SetDialHook(nil)
		transport.SetHostRegistrar(nil)
	})

	tr, err := New("bitrix", path, pub, "", nil, transport.DefaultConfig())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer tr.Stop()

	wantRegistered := []string{"bitrix|entry.example.test", "bitrix|flip-region.example.test"}
	wantDialed := []string{"entry.example.test:443", "flip-region.example.test:443"}
	deadline := time.Now().Add(3 * time.Second)
	for {
		mu.Lock()
		gotReg, gotDial := len(registered), len(dialed)
		mu.Unlock()
		if gotReg == len(wantRegistered) && gotDial == len(wantDialed) {
			break
		}
		if time.Now().After(deadline) {
			mu.Lock()
			t.Fatalf("registered=%v dialed=%v", registered, dialed)
			mu.Unlock()
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, key := range wantRegistered {
		if !registered[key] {
			t.Fatalf("legacy carrier host %s was not registered: %v", key, registered)
		}
	}
	for _, address := range wantDialed {
		if !dialed[address] {
			t.Fatalf("dial hook did not see %s: %v", address, dialed)
		}
	}
}
