package okturn

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestNormalizeHash(t *testing.T) {
	cases := map[string]string{
		"https://ok.ru/joincall/abc123":          "abc123",
		"https://ok.ru/joincall/abc123/":         "abc123",
		"https://ok.ru/joincall/abc123?foo=bar":  "abc123",
		"abc123":                                 "abc123",
		"  https://ok.ru/joincall/abc123  ":      "abc123",
		"https://ok.ru/some/other/path/abc123":   "abc123",
		"https://ok.ru/joincall/abc123#fragment": "abc123",
	}
	for in, want := range cases {
		if got := normalizeHash(in); got != want {
			t.Errorf("normalizeHash(%q) = %q, want %q", in, got, want)
		}
	}
	if got := normalizeHash(""); got != "" {
		t.Errorf("normalizeHash(empty) = %q, want empty", got)
	}
}

func TestFetchWithFakeBackend(t *testing.T) {
	var gotJoinLink string
	var gotAnonymToken string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/joincall/"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("<html>call page</html>"))
		case r.URL.Path == "/dk":
			_, _ = w.Write([]byte(`<div data-user-token="0123456789abcdef0123456789abcdef"></div>`))
		case r.URL.Path == "/fb.do":
			_ = r.ParseForm()
			switch r.Form.Get("method") {
			case "auth.anonymLogin":
				_, _ = w.Write([]byte(`{"session_key":"session-1"}`))
			case "vchat.joinConversationByLink":
				gotJoinLink = r.Form.Get("joinLink")
				gotAnonymToken = r.Form.Get("anonymToken")
				_, _ = w.Write([]byte(`{
					"turn_server": {"username":"u","credential":"p","urls":["turn:1.2.3.4:19302","turn:5.6.7.8:19302"]},
					"stun_server": {"urls":["stun:1.2.3.4:19302"]},
					"endpoint": "endpoint-1"
				}`))
			default:
				http.Error(w, "unexpected method", http.StatusBadRequest)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	creds, err := FetchWith(context.Background(), "abc123", Options{
		JoinBase: srv.URL,
		APIBase:  srv.URL,
		HTTP:     srv.Client(),
	})
	if err != nil {
		t.Fatalf("FetchWith: %v", err)
	}
	if gotJoinLink != srv.URL+"/joincall/abc123" {
		t.Errorf("joinLink = %q", gotJoinLink)
	}
	if gotAnonymToken != "0123456789abcdef0123456789abcdef" {
		t.Errorf("anonymToken = %q", gotAnonymToken)
	}
	if creds.Username != "u" || creds.Password != "p" {
		t.Errorf("creds = %+v", creds)
	}
	if len(creds.URLs) != 2 || creds.URLs[0] != "turn:1.2.3.4:19302" {
		t.Errorf("urls = %v", creds.URLs)
	}
	if len(creds.STUNURLs) != 1 || creds.STUNURLs[0] != "stun:1.2.3.4:19302" {
		t.Errorf("stun urls = %v", creds.STUNURLs)
	}
	if creds.Endpoint != "endpoint-1" {
		t.Errorf("endpoint = %q", creds.Endpoint)
	}
}

func TestFetchRejectsEmptyHash(t *testing.T) {
	if _, err := Fetch(context.Background(), "  "); err == nil {
		t.Fatal("expected an error for an empty call hash")
	}
}

func TestAPIError(t *testing.T) {
	if got := apiError(map[string]interface{}{}); got != "" {
		t.Errorf("apiError(empty) = %q", got)
	}
	got := apiError(map[string]interface{}{"error_code": float64(7), "error_msg": "denied"})
	if !strings.Contains(got, "7") || !strings.Contains(got, "denied") {
		t.Errorf("apiError = %q", got)
	}
}
