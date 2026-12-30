package share

import (
	"bytes"
	"compress/flate"
	"encoding/base64"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// packed wraps raw bytes the way a link carries its JSON.
func packed(t *testing.T, raw []byte) string {
	t.Helper()
	var buf bytes.Buffer
	w, _ := flate.NewWriter(&buf, flate.BestCompression)
	w.Write(raw)
	w.Close()
	return Prefix + base64.RawURLEncoding.EncodeToString(buf.Bytes())
}

// Every way a link can fail has its code: the apps word the problem from
// it, so a new failure without one would reach users as raw English.
func TestReadCodes(t *testing.T) {
	good, err := Encode(sample())
	if err != nil {
		t.Fatal(err)
	}
	big := `{"name":"` + strings.Repeat("x", maxPayload) + `","transports":[{"type":"mailru","url":"u"}]}`
	for _, tc := range []struct{ name, link, code string }{
		{"not a link", "https://example.com", CodeNotLink},
		{"other version", "openflux://v2/abc", CodeUnsupportedVersion},
		{"case changed", strings.ToUpper(good), CodeCaseChanged},
		{"not base64", Prefix + "!!!", CodeDamaged},
		{"cut short", good[:len(good)-12], CodeDamaged},
		{"too large", packed(t, []byte(big)), CodeTooLarge},
		{"not a config", packed(t, []byte("[1,2]")), CodeBadPayload},
	} {
		r := Read(tc.link)
		if r.Code != tc.code || r.Error == "" || r.Config != nil {
			t.Errorf("%s: %+v, want code %s", tc.name, r, tc.code)
		}
	}
	if r := Read(good); r.Error != "" || r.Config == nil || r.Context != sample().Context {
		t.Fatalf("good link: %+v", r)
	}
}

func TestMakeCodes(t *testing.T) {
	doc := Transport{Type: "mailru", URL: "https://cloud.mail.ru/public/AbCd/EfGh"}
	for _, tc := range []struct {
		name        string
		c           Config
		code, param string
	}{
		{"no transports", Config{}, CodeNoTransports, ""},
		{"several, classic", Config{Transports: []Transport{doc, doc}}, CodeNeedsSession, ""},
		{"session, short key", Config{Negotiate: true, Secret: "short", Transports: []Transport{doc}}, CodeSessionSecret, "16"},
		{"classic, short key", Config{Secret: "short", Transports: []Transport{doc}}, CodeShortSecret, "16"},
		{"codec", Config{Codec: "zip", Transports: []Transport{doc}}, CodeUnknownCodec, "zip"},
		{"removed yandex", Config{Transports: []Transport{{Type: "yandex"}}}, CodeUnknownTransport, "yandex"},
		{"removed vyandex", Config{Transports: []Transport{{Type: "vyandex"}}}, CodeUnknownTransport, "vyandex"},
		{"removed boards", Config{Transports: []Transport{{Type: "boards"}}}, CodeUnknownTransport, "boards"},
		{"removed oneme", Config{Transports: []Transport{{Type: "oneme"}}}, CodeUnknownTransport, "oneme"},
		{"removed direct", Config{Transports: []Transport{{Type: "direct"}}}, CodeUnknownTransport, "direct"},
		{"unknown", Config{Transports: []Transport{{Type: "carrier-pigeon"}}}, CodeUnknownTransport, "carrier-pigeon"},
	} {
		r := Make(tc.c)
		if r.Code != tc.code || r.Param != tc.param || r.Link != "" {
			t.Errorf("%s: %+v, want %s/%q", tc.name, r, tc.code, tc.param)
		}
	}
	if r := MakeJSON("{"); r.Code != CodeBadConfig {
		t.Errorf("bad JSON: %+v", r)
	}
	if _, err := MakeLink(Config{}); err == nil || err.(*Error).Code != CodeNoTransports {
		t.Errorf("MakeLink error %v", err)
	}
}

// One configuration, however an app spells it, gives one link, and that
// link reads back as the configuration that went in.
func TestMakeIsCanonical(t *testing.T) {
	const docURL = "https://cloud.mail.ru/public/AbCd/EfGh"
	key := "a shared secret of 32 characters"
	base := Config{Name: "node", Negotiate: true, Secret: key, Transports: []Transport{
		{Type: "mailru", URL: docURL, Priority: 100},
		{Type: "cupsonline", URL: "WyJhIl0", Priority: 50},
	}}
	want := Make(base)
	if want.Error != "" || want.Config.Context != docURL {
		t.Fatalf("context not filled by the rule: %+v", want)
	}
	spelled := base
	spelled.Codec = "batched"
	spelled.Context = " " + docURL + " "
	spelled.Transports = []Transport{
		{Type: " mailru", Name: "mailru", URL: docURL + "  ", Priority: 100},
		{Type: "cupsonline", URL: " WyJhIl0 ", Priority: 50},
	}
	if got := Make(spelled); got.Link != want.Link {
		t.Errorf("spelled differently, linked differently:\n%s\n%s", got.Link, want.Link)
	}
	// A lone carrier is not ranked: apps that keep a priority and apps that
	// do not export the same link.
	lone := Config{Secret: key, Transports: []Transport{{Type: "mailru", URL: "https://cloud.mail.ru/public/x", Priority: 100}}}
	unranked := lone
	unranked.Transports = []Transport{{Type: "mailru", URL: "https://cloud.mail.ru/public/x"}}
	if a, b := Make(lone), Make(unranked); a.Link != b.Link || a.Config.Transports[0].Priority != 0 {
		t.Errorf("lone carrier: %+v vs %+v", a, b)
	}
	back := Read(want.Link)
	if !reflect.DeepEqual(back.Config, want.Config) || back.Context != want.Context {
		t.Errorf("read back %+v, made %+v", back.Config, want.Config)
	}

	for _, tc := range []struct {
		name    string
		c       Config
		context string
	}{
		{"classic document with a key", Config{Secret: key, Transports: []Transport{{Type: "mailru", URL: "https://cloud.mail.ru/public/x/y"}}}, "https://cloud.mail.ru/public/x/y"},
		{"cups rooms", Config{Secret: key, Transports: []Transport{{Type: "cupsonline", URL: "WyJhIl0"}}}, "http://#"},
		{"explicit kept", Config{Negotiate: true, Secret: key, Context: "https://x/y", Transports: []Transport{{Type: "mailru", URL: "https://cloud.mail.ru/public/x/y"}}}, "https://x/y"},
		{"no key, no context", Config{Context: "https://x/y", Transports: []Transport{{Type: "mailru", URL: "https://cloud.mail.ru/public/x/y"}}}, ""},
	} {
		r := Make(tc.c)
		if r.Error != "" || r.Config.Context != tc.context || r.Context != tc.context {
			t.Errorf("%s: %+v, want context %q", tc.name, r, tc.context)
		}
	}
}

// The JSON the apps parse: field names are the contract.
func TestResultJSON(t *testing.T) {
	var fail map[string]string
	json.Unmarshal([]byte(Read("nope").JSON()), &fail)
	if fail["code"] != CodeNotLink || fail["error"] == "" {
		t.Errorf("failure JSON %v", fail)
	}
	var ok struct {
		Config  *Config `json:"config"`
		Context string  `json:"context"`
		Link    string  `json:"link"`
	}
	json.Unmarshal([]byte(Make(sample()).JSON()), &ok)
	if ok.Config == nil || ok.Link == "" || ok.Context != sample().Context {
		t.Errorf("success JSON %+v", ok)
	}
}
