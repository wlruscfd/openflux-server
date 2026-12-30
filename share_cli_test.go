package main

import (
	"strings"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/provision"
	"github.com/p1neappleXpress/OpenFlux/share"
)

func TestShareConfigFromExitSpecs(t *testing.T) {
	mailru := "https://cloud.mail.ru/public/AbCd/EfGh"
	specs := []transportSpec{
		{Name: "mailru", Type: "mailru", Priority: 90, URL: mailru},
		{Name: "dion", Type: "dion", Priority: 50, URL: "https://dion.vc/event/test"},
	}
	c, skipped := shareConfig(specs, true, codecBatched, "a shared secret of 32 characters", mailru, "203.0.113.7", nil)
	if len(skipped) != 0 {
		t.Fatalf("skipped = %v", skipped)
	}
	link, err := share.Encode(c)
	if err != nil {
		t.Fatal(err)
	}
	got, err := share.Decode(link)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Negotiate || got.Context != mailru || len(got.Transports) != 2 ||
		got.Transports[0].URL != mailru || got.Transports[1].URL != "https://dion.vc/event/test" {
		t.Fatalf("decoded %+v", got)
	}
}

type fakeRooms struct{ list string }

func (f *fakeRooms) RoomList() string        { return f.list }
func (f *fakeRooms) OnRoomList(func(string)) {}

func TestShareConfigCarriesCreatedCupsRooms(t *testing.T) {
	specs := []transportSpec{{Name: "cupsonline", Type: "cupsonline", Priority: 50}}
	rooms := map[string]roomLister{"cupsonline": &fakeRooms{}}

	_, skipped := shareConfig(specs, true, codecBatched, "a shared secret of 32 characters", "http://#", "", rooms)
	if len(skipped) != 1 || !strings.HasPrefix(skipped[0], "cupsonline") {
		t.Fatalf("skipped = %v, want cupsonline left out before its rooms exist", skipped)
	}

	rooms["cupsonline"].(*fakeRooms).list = "WyJyb29tLTEiXQ"
	c, skipped := shareConfig(specs, true, codecBatched, "a shared secret of 32 characters", "http://#", "", rooms)
	if len(skipped) != 0 || len(c.Transports) != 1 || c.Transports[0].URL != "WyJyb29tLTEiXQ" {
		t.Fatalf("transports %+v, skipped %v", c.Transports, skipped)
	}
}

func TestLinkCommandsAnswerLikeShare(t *testing.T) {
	const key = "a shared secret of 32 characters"
	const mailru = "https://cloud.mail.ru/public/AbCd/EfGh"
	cfg := `{"name":"node","negotiate":true,"secret":"` + key + `",` +
		`"transports":[{"type":"mailru","url":"` + mailru + `","priority":100}]}`
	var out strings.Builder
	if code := runMakeLink("-", strings.NewReader(cfg), &out); code != 0 {
		t.Fatalf("--make-link exit %d: %s", code, out.String())
	}
	made := share.MakeJSON(cfg)
	if out.String() != made.JSON()+"\n" {
		t.Fatalf("--make-link %s, share.MakeJSON %s", out.String(), made.JSON())
	}

	wrapped := made.Link[:40] + "\r\n" + made.Link[40:]
	out.Reset()
	if code := runParseLink("-", strings.NewReader(wrapped), &out); code != 0 || out.String() != share.Read(made.Link).JSON()+"\n" {
		t.Fatalf("--parse-link exit %d: %s", code, out.String())
	}
	out.Reset()
	if code := runParseLink("https://example.com", nil, &out); code != 1 || !strings.Contains(out.String(), `"code":"not_link"`) {
		t.Fatalf("--parse-link on garbage: exit %d %s", code, out.String())
	}

	link, err := provision.ShareLink("node", key, "203.0.113.7", 9443,
		[]provision.ChannelTransport{{Type: "mailru", URL: mailru}})
	want := share.Make(share.Config{Name: "node", Negotiate: true, Secret: key, Context: mailru,
		Transports: []share.Transport{{Type: "mailru", URL: mailru, Priority: 90}}})
	if err != nil || link != want.Link {
		t.Fatalf("wizard link %q (%v), share.Make %q", link, err, want.Link)
	}
}
