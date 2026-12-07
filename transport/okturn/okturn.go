package okturn

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"regexp"
	"strings"
	"time"
)

//go:embed cacert_bundle.crt
var caPEM []byte

const ApplicationKey = "CPCCMQKGDIHBABABA"

const gwtPrefix = "c6f3696b"

const defaultUA = "Mozilla/5.0 (Linux; Android 13; SM-S918B) AppleWebKit/537.36 " +
	"(KHTML, like Gecko) Chrome/146.0.0.0 Mobile Safari/537.36"

var userTokenRe = regexp.MustCompile(`data-user-token="([^"]+)"`)

var titleRe = regexp.MustCompile(`(?is)<title[^>]*>([^<]*)</title>`)

func htmlTitle(body []byte) string {
	m := titleRe.FindSubmatch(body)
	if len(m) != 2 {
		return ""
	}
	return strings.TrimSpace(string(m[1]))
}

type Credentials struct {
	Username string   `json:"username"`
	Password string   `json:"password"`
	URLs     []string `json:"urls"`
	STUNURLs []string `json:"stun_urls,omitempty"`
	Endpoint string   `json:"endpoint,omitempty"`
}

type Options struct {
	UserAgent string
	Timeout   time.Duration
	RootCAs   *x509.CertPool
	HTTP      *http.Client
	JoinBase  string
	APIBase   string
	AuthToken string
	Cookies   string
}

const (
	defaultJoinBase = "https://ok.ru"
	defaultAPIBase  = "https://calls.okcdn.ru"
)

func Fetch(ctx context.Context, joinLinkOrHash string) (*Credentials, error) {
	return FetchWith(ctx, joinLinkOrHash, Options{})
}

func FetchWith(ctx context.Context, joinLinkOrHash string, opt Options) (*Credentials, error) {
	hash := normalizeHash(joinLinkOrHash)
	if hash == "" {
		return nil, fmt.Errorf("empty OK call hash")
	}
	joinBase := strings.TrimRight(strings.TrimSpace(opt.JoinBase), "/")
	if joinBase == "" {
		joinBase = defaultJoinBase
	}
	apiBase := strings.TrimRight(strings.TrimSpace(opt.APIBase), "/")
	if apiBase == "" {
		apiBase = defaultAPIBase
	}
	joinURL := joinBase + "/joincall/" + hash

	client := opt.HTTP
	if client == nil {
		jar, _ := cookiejar.New(nil)
		tr := http.DefaultTransport.(*http.Transport).Clone()
		if opt.RootCAs != nil {
			tr.TLSClientConfig = &tls.Config{RootCAs: opt.RootCAs}
		} else if len(caPEM) > 0 {
			pool := x509.NewCertPool()
			pool.AppendCertsFromPEM(caPEM)
			tr.TLSClientConfig = &tls.Config{RootCAs: pool}
		}
		client = &http.Client{Transport: tr, Jar: jar}
	}
	if opt.Timeout > 0 {
		client.Timeout = opt.Timeout
	}
	if client.Timeout == 0 {
		client.Timeout = 20 * time.Second
	}
	ua := opt.UserAgent
	if ua == "" {
		ua = defaultUA
	}

	cookies := strings.TrimSpace(opt.Cookies)
	setHeaders := func(req *http.Request, referer string) {
		req.Header.Set("User-Agent", ua)
		req.Header.Set("Accept-Language", "ru-RU,ru;q=0.9,en;q=0.8")
		if referer != "" {
			req.Header.Set("Referer", referer)
		}
		req.Header.Set("Origin", joinBase)
		if cookies != "" {
			req.Header.Set("Cookie", cookies)
		}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, joinURL, nil)
	if err != nil {
		return nil, err
	}
	setHeaders(req, "")
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("load joincall: %w", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	authToken := strings.TrimSpace(opt.AuthToken)
	if authToken == "" && cookies != "" {
		for _, part := range strings.Split(cookies, ";") {
			p := strings.TrimSpace(part)
			if strings.HasPrefix(p, "AUTH_TOKEN=") {
				authToken = strings.TrimPrefix(p, "AUTH_TOKEN=")
				break
			}
		}
	}
	var anonymToken string
	if authToken == "" {
		anonymToken, err = fetchAnonymToken(ctx, client, setHeaders, hash, joinURL, joinBase)
		if err != nil {
			return nil, err
		}
	}
	sessionKey, err := anonymLogin(ctx, client, setHeaders, apiBase, authToken)
	if err != nil {
		return nil, fmt.Errorf("auth.anonymLogin: %w", err)
	}
	return joinByLink(ctx, client, setHeaders, joinURL, sessionKey, anonymToken, apiBase)
}

func normalizeHash(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimRight(s, "/")
	if i := strings.LastIndex(s, "/joincall/"); i >= 0 {
		s = s[i+len("/joincall/"):]
	} else if i := strings.LastIndexAny(s, "/?#"); i >= 0 {
		s = s[i+1:]
	}
	if i := strings.IndexAny(s, "?#"); i >= 0 {
		s = s[:i]
	}
	return strings.TrimSpace(s)
}

func fetchAnonymToken(ctx context.Context, client *http.Client,
	setHeaders func(*http.Request, string), hash, joinURL, joinBase string) (string, error) {

	dkURL := fmt.Sprintf(
		"%s/dk?cmd=VideoChatCall&st.call.link=%s&st.call.dir=JOINING"+
			"&st.call.ft=CALL_AUDIO&st.cmd=anonymJoinCall&st.location=landing_anonym",
		joinBase, url.QueryEscape(hash))

	attempts := []string{
		gwtPrefix + "T" + fmt.Sprintf("%d", time.Now().UnixMilli()),
		"",
	}
	var lastErr error
	for _, gwt := range attempts {
		form := url.Values{}
		form.Set("st.call.anonymName", randomName())
		if gwt != "" {
			form.Set("gwt.requested", gwt)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, dkURL,
			strings.NewReader(form.Encode()))
		if err != nil {
			return "", err
		}
		setHeaders(req, joinURL)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("X-Requested-With", "XMLHttpRequest")
		req.Header.Set("Accept", "*/*")

		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			lastErr = err
			continue
		}
		if m := userTokenRe.FindSubmatch(body); len(m) == 2 {
			return string(m[1]), nil
		}
		lastErr = fmt.Errorf("no data-user-token in /dk response (%d bytes, title=%q)", len(body), htmlTitle(body))
	}
	return "", lastErr
}

func anonymLogin(ctx context.Context, client *http.Client,
	setHeaders func(*http.Request, string), apiBase, authToken string) (string, error) {

	var sd string
	if authToken == "" {
		sd = fmt.Sprintf(`{"version":2,"device_id":"%s","client_version":1.1,"client_type":"SDK_JS"}`, uuid4())
	} else {
		sd = fmt.Sprintf(`{"version":3,"auth_token":"%s","client_type":"SDK_JS","client_version":"1.1","device_id":"%s"}`, authToken, uuid4())
	}
	resp, err := postForm(ctx, client, setHeaders, apiBase+"/fb.do", url.Values{
		"session_data":    {sd},
		"method":          {"auth.anonymLogin"},
		"format":          {"JSON"},
		"application_key": {ApplicationKey},
	})
	if err != nil {
		return "", err
	}
	if e := apiError(resp); e != "" {
		return "", fmt.Errorf("%s", e)
	}
	sk, _ := resp["session_key"].(string)
	if sk == "" {
		return "", fmt.Errorf("no session_key")
	}
	return sk, nil
}

func joinByLink(ctx context.Context, client *http.Client,
	setHeaders func(*http.Request, string), joinURL, sessionKey, anonymToken, apiBase string) (*Credentials, error) {

	form := url.Values{
		"joinLink":        {joinURL},
		"isVideo":         {"false"},
		"protocolVersion": {"5"},
		"method":          {"vchat.joinConversationByLink"},
		"format":          {"JSON"},
		"application_key": {ApplicationKey},
		"session_key":     {sessionKey},
	}
	if anonymToken != "" {
		form.Set("anonymToken", anonymToken)
	}
	resp, err := postForm(ctx, client, setHeaders, apiBase+"/fb.do", form)
	if err != nil {
		return nil, err
	}
	if e := apiError(resp); e != "" {
		return nil, fmt.Errorf("%s", e)
	}
	ts, ok := resp["turn_server"].(map[string]interface{})
	if !ok {
		return nil, fmt.Errorf("no turn_server in response")
	}
	c := &Credentials{}
	c.Username, _ = ts["username"].(string)
	c.Password, _ = ts["credential"].(string)
	if raw, ok := ts["urls"].([]interface{}); ok {
		for _, u := range raw {
			if s, ok := u.(string); ok {
				c.URLs = append(c.URLs, s)
			}
		}
	}
	if ss, ok := resp["stun_server"].(map[string]interface{}); ok {
		if raw, ok := ss["urls"].([]interface{}); ok {
			for _, u := range raw {
				if s, ok := u.(string); ok {
					c.STUNURLs = append(c.STUNURLs, s)
				}
			}
		}
	}
	c.Endpoint, _ = resp["endpoint"].(string)
	if c.Username == "" || c.Password == "" || len(c.URLs) == 0 {
		return nil, fmt.Errorf("incomplete turn_server")
	}
	return c, nil
}

func postForm(ctx context.Context, client *http.Client,
	setHeaders func(*http.Request, string), endpoint string, form url.Values) (map[string]interface{}, error) {

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint,
		strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	setHeaders(req, "https://ok.ru/")
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "*/*")
	req.Header.Set("Sec-Fetch-Site", "same-site")
	req.Header.Set("Sec-Fetch-Mode", "cors")
	req.Header.Set("Sec-Fetch-Dest", "empty")

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var m map[string]interface{}
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	return m, nil
}

func apiError(resp map[string]interface{}) string {
	code, ok := resp["error_code"].(float64)
	if !ok || code == 0 {
		return ""
	}
	msg, _ := resp["error_msg"].(string)
	return fmt.Sprintf("calls API error_code=%.0f: %s", code, msg)
}

func uuid4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

var namePrefixes = []string{"Алекс", "Мария", "Дмитр", "Анна", "Серг", "Ольга", "Павел", "Ирина"}

func randomName() string {
	var b [2]byte
	_, _ = rand.Read(b[:])
	return namePrefixes[int(b[0])%len(namePrefixes)] + fmt.Sprintf("%d", int(b[1]))
}
