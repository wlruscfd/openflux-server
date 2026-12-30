package mobile

import (
	"encoding/json"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/share"
)

func TestExitShareLinkRequiresRunningAndBuildsLink(t *testing.T) {
	if _, err := ExitShareLink("", "x"); err == nil {
		t.Fatal("a link was produced while the exit is not running")
	}
	const doc = "https://dion.vc/event/test"
	exitNode.mu.Lock()
	exitNode.share = &share.Config{
		Negotiate: true,
		Secret:    testSecret,
		Context:   doc,
		Transports: []share.Transport{
			{Type: "dion", URL: doc, Priority: 100},
		},
	}
	exitNode.mu.Unlock()
	t.Cleanup(func() {
		exitNode.mu.Lock()
		exitNode.share, exitNode.rooms = nil, nil
		exitNode.mu.Unlock()
	})

	link, err := ExitShareLink("", "Pixel")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := ParseShareLink(link)
	if err != nil {
		t.Fatal(err)
	}
	var c share.Config
	if err := json.Unmarshal([]byte(raw), &c); err != nil {
		t.Fatal(err)
	}
	if c.Name != "Pixel" || !c.Negotiate || c.Context != doc || c.Secret != testSecret || len(c.Transports) != 1 || c.Transports[0].Type != "dion" || c.Transports[0].URL != doc {
		t.Fatalf("link carries %+v", c)
	}
}

func TestParseShareLinkRejectsGarbage(t *testing.T) {
	if _, err := ParseShareLink("https://example.com"); err == nil {
		t.Fatal("accepted a non-openflux link")
	}
}

type fakeRooms string

func (f fakeRooms) RoomList() string { return string(f) }

func TestExitShareLinkCarriesCreatedCupsRooms(t *testing.T) {
	tmpl := exitShareSession(`[{"name":"cupsonline","type":"cupsonline","priority":50}]`, "a shared secret of 32 characters")
	if tmpl == nil || len(tmpl.Transports) != 1 || tmpl.Transports[0].URL != "" {
		t.Fatalf("template %+v", tmpl)
	}
	exitNode.mu.Lock()
	exitNode.share, exitNode.rooms = tmpl, map[string]roomLister{"cupsonline": fakeRooms("WyJyb29tLTEiXQ")}
	exitNode.mu.Unlock()
	t.Cleanup(func() {
		exitNode.mu.Lock()
		exitNode.share, exitNode.rooms = nil, nil
		exitNode.mu.Unlock()
	})

	link, err := ExitShareLink("", "Phone")
	if err != nil {
		t.Fatal(err)
	}
	c, err := share.Decode(link)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Transports) != 1 || c.Transports[0].URL != "WyJyb29tLTEiXQ" {
		t.Fatalf("transports %+v", c.Transports)
	}
}

func TestReadMakeShareLinkAnswerLikeShare(t *testing.T) {
	cfg := `{"negotiate":true,"secret":"a shared secret of 32 characters","codec":"batched",` +
		`"transports":[{"type":"mailru","url":"https://cloud.mail.ru/public/AbCd/EfGh","priority":100},{"type":"dion","url":"https://dion.vc/event/test","priority":50}]}`
	made := MakeShareLink(cfg)
	if made != share.MakeJSON(cfg).JSON() {
		t.Fatalf("MakeShareLink %s", made)
	}
	link := share.MakeJSON(cfg).Link
	for _, in := range []string{link, " " + link[:30] + "\n" + link[30:], "https://example.com"} {
		if got := ReadShareLink(in); got != share.Read(in).JSON() {
			t.Errorf("ReadShareLink(%q) = %s", in, got)
		}
	}
	const doc = "https://cloud.mail.ru/public/DEmN/ETbZW2MPY"
	node, err := NodeShareLink("node", `[{"type":"mailru","url":"`+doc+`"}]`, "a shared secret of 32 characters", "203.0.113.7", 9443)
	want := share.Make(share.Config{Name: "node", Negotiate: true, Secret: "a shared secret of 32 characters", Context: doc,
		Transports: []share.Transport{{Type: "mailru", URL: doc, Priority: 90}}})
	if err != nil || node != want.Link {
		t.Errorf("NodeShareLink %q (%v), want %q", node, err, want.Link)
	}
}
