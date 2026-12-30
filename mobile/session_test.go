package mobile

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

const testSecret = "mobile session test secret"

func TestBuildSessionConnectsOverMock(t *testing.T) {
	installMockFactory(t)
	const room = "mock://session-test"
	exit, err := transport.NewSession(transport.PeerParameters{
		Capabilities:  transport.CapabilityIPv4 | transport.CapabilityTCP | transport.CapabilityUDP,
		MaxPacketSize: transport.MaxNegotiatedPacket,
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := exit.AddTransport("mock", newMockTransport(room, true), testSecret, room, 100); err != nil {
		t.Fatal(err)
	}
	if err := exit.Start(); err != nil {
		t.Fatal(err)
	}
	defer exit.Stop()

	specs := fmt.Sprintf(`[{"name":"mock","type":"mock","url":%q,"priority":100}]`, room)
	phone, err := buildSession(specs, testSecret, false)
	if err != nil {
		t.Fatal(err)
	}
	defer phone.Stop()
	if err := phone.Start(); err != nil {
		t.Fatalf("handshake over mock: %v", err)
	}
	if got := CurrentTransport(); got != "mock" {
		t.Fatalf("CurrentTransport = %q, want mock", got)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !exit.IsConnected() {
		if time.Now().After(deadline) {
			t.Fatal("exit did not see the phone")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func contextOf(t *testing.T, specs []sessionSpec) string {
	t.Helper()
	b, err := json.Marshal(specs)
	if err != nil {
		t.Fatal(err)
	}
	_, ctx, _, err := parseSessionSpecs(string(b))
	if err != nil {
		t.Fatal(err)
	}
	return ctx
}

func TestSessionContextPrefersHighestPriorityURL(t *testing.T) {
	specs := []sessionSpec{
		{Name: "mailru", Type: "mailru", URL: "https://cloud.mail.ru/public/AbCd/EfGh", Priority: 10},
		{Name: "dion", Type: "dion", Priority: 100, URL: "https://dion.vc/event/test"},
		{Name: "telemost", Type: "telemost", URL: "https://telemost.yandex.ru/j/1", Priority: 50},
	}
	if got := contextOf(t, specs); got != "https://dion.vc/event/test" {
		t.Fatalf("context = %q", got)
	}
	if got := contextOf(t, []sessionSpec{{Name: "dion", Type: "dion"}}); got != "http://#" {
		t.Fatalf("context without URLs = %q", got)
	}
}

// The exit creates the cupsonline room list only when it starts, so the
// core leaves it out of the context; the phone must too.
func TestSessionContextSkipsCupsonline(t *testing.T) {
	specs := []sessionSpec{
		{Name: "cupsonline", Type: "cupsonline", URL: "room-list", Priority: 100},
		{Name: "telemost", Type: "telemost", URL: "https://telemost.yandex.ru/j/1", Priority: 50},
	}
	if got := contextOf(t, specs); got != "https://telemost.yandex.ru/j/1" {
		t.Fatalf("context = %q", got)
	}
	if got := contextOf(t, specs[:1]); got != "http://#" {
		t.Fatalf("context of a cupsonline-only session = %q", got)
	}
}

// A link's explicit context wins, and the derived one stays an alternate.
func TestSessionContextFromLink(t *testing.T) {
	_, ctx, alts, err := parseSessionSpecs(`{"context":"https://x/ctx","transports":[{"name":"telemost","type":"telemost","url":"https://telemost.yandex.ru/j/1","priority":100}]}`)
	if err != nil {
		t.Fatal(err)
	}
	if ctx != "https://x/ctx" {
		t.Fatalf("context = %q", ctx)
	}
	found := false
	for _, a := range alts {
		found = found || a == "https://telemost.yandex.ru/j/1"
	}
	if !found {
		t.Fatalf("derived context missing from alternates %q", alts)
	}
}

// A classic exit's link names the context the classic client derives.
func TestClassicShareContext(t *testing.T) {
	if c := exitShareClassic("mailru", "https://cloud.example/m", "0123456789abcdef", "batched"); c.Context != "https://cloud.example/m" {
		t.Fatalf("mailru context = %q", c.Context)
	}
	if c := exitShareClassic("cupsonline", "room-list", "0123456789abcdef", "batched"); c.Context != "http://#" {
		t.Fatalf("cupsonline context = %q", c.Context)
	}
}
