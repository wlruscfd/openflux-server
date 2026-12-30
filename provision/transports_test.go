package provision

import (
	"strings"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/share"
)

const (
	testMailru = "https://cloud.mail.ru/public/DEmN/ETbZW2MPY"
	testRooms  = "WyJyb29tLTEiLCJyb29tLTIiXQ"
)

func TestCheckTransportsCleansAndOrders(t *testing.T) {
	got, err := CheckTransports([]ChannelTransport{
		{Type: "cupsonline", URL: testRooms},
		{Type: "mailru", URL: " " + testMailru + "/?weblink=x "},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []ChannelTransport{{"mailru", testMailru}, {"cupsonline", testRooms}}
	if len(got) != len(want) {
		t.Fatalf("got %+v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	}
	if got, err := CheckTransports(nil); err != nil || len(got) != 0 {
		t.Fatalf("no transports: %v %v", got, err)
	}
}

func TestCheckTransportsRefuses(t *testing.T) {
	for name, ts := range map[string][]ChannelTransport{
		"twice":        {{"mailru", testMailru}, {"mailru", testMailru}},
		"unknown":      {{"boards", "https://boards.yandex.ru/whiteboard/?hash=1"}},
		"direct":       {{"direct", "1.2.3.4:5"}},
		"max":          {{"oneme", "token"}},
		"vyandex":      {{"vyandex", "https://docs.yandex.ru/edit/d/AbCdEfGhIjKlMnOpQrStUv"}},
		"yandex":       {{"yandex", "https://docs.yandex.ru/edit/d/AbCdEfGhIjKlMnOpQrStUv"}},
		"mailru link":  {{"mailru", "https://cloud.mail.ru/home/doc.docx"}},
		"mailru other": {{"mailru", "https://evil.example/public/a/b"}},
		"rooms":        {{"cupsonline", "not base64!"}},
		"no rooms":     {{"cupsonline", ""}},
		"newline":      {{"mailru", testMailru + "\nkey=0"}},
	} {
		if _, err := CheckTransports(ts); err == nil {
			t.Errorf("%s: accepted %+v", name, ts)
		}
	}
}

func TestSessionContextPicksTheTopDocument(t *testing.T) {
	for _, c := range []struct {
		ts   []ChannelTransport
		want string
	}{
		{[]ChannelTransport{{"cupsonline", testRooms}, {"mailru", testMailru}}, testMailru},
		{[]ChannelTransport{{"cupsonline", testRooms}}, "http://#"},
		{nil, "http://#"},
	} {
		if got := SessionContext(c.ts); got != c.want {
			t.Errorf("SessionContext(%+v) = %q, want %q", c.ts, got, c.want)
		}
	}
}

func TestShareLinkCarriesTheChosenTransports(t *testing.T) {
	key := strings.Repeat("ab", 32)
	link, err := ShareLink("Нода", key, "203.0.113.5", 8445, []ChannelTransport{{"cupsonline", testRooms}, {"mailru", testMailru}})
	if err != nil {
		t.Fatal(err)
	}
	c, err := share.Decode(link)
	if err != nil {
		t.Fatal(err)
	}
	if !c.Negotiate || c.Secret != key || c.Context != testMailru || c.Name != "Нода" {
		t.Fatalf("link: %+v", c)
	}
	want := []share.Transport{
		{Type: "mailru", URL: testMailru, Priority: 90},
		{Type: "cupsonline", URL: testRooms, Priority: 70},
	}
	if len(c.Transports) != len(want) {
		t.Fatalf("transports: %+v", c.Transports)
	}
	for i := range want {
		if c.Transports[i] != want[i] {
			t.Fatalf("transport %d: %+v, want %+v", i, c.Transports[i], want[i])
		}
	}
	if _, err := ShareLink("x", key, "203.0.113.5", 8445, nil); err == nil {
		t.Fatal("no carriers must fail")
	}
}

func TestChannelConfigLines(t *testing.T) {
	ch := Channel{ID: "of-abc", Transports: []ChannelTransport{{"mailru", testMailru}, {"cupsonline", testRooms}}, AutoUpdate: true}
	cfg, err := ch.config()
	if err != nil {
		t.Fatal(err)
	}
	want := "channel=of-abc\nmailru=" + testMailru + "\ncupsonline=" + testRooms + "\nautoupdate=yes\n"
	if cfg != want {
		t.Fatalf("config:\n%s\nwant:\n%s", cfg, want)
	}
	ch.Port, ch.AutoUpdate, ch.Transports = 20001, false, nil
	if cfg, _ = ch.config(); cfg != "channel=of-abc\nport=20001\nautoupdate=no\n" {
		t.Fatalf("no transports config:\n%s", cfg)
	}
	ch.Transports = []ChannelTransport{{"mailru", testMailru + "\nkey=" + strings.Repeat("0", 64)}}
	if _, err := ch.config(); err == nil {
		t.Fatal("a line break in a link must not reach the script")
	}
}
