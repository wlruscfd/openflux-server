package provision

import (
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/p1neappleXpress/OpenFlux/share"
	"github.com/p1neappleXpress/OpenFlux/transport"
)

type ChannelTransport struct {
	Type string `json:"type"`
	URL  string `json:"url"`
}

var transportPriority = map[string]int{"mailru": 90, "cupsonline": 70}

var (
	mailruDocURL = regexp.MustCompile(`^https://cloud\.mail\.ru/public/[A-Za-z0-9_-]{2,64}/[A-Za-z0-9_-]{2,128}$`)
	cupsRoomList = regexp.MustCompile(`^[A-Za-z0-9_-]{8,}$`)
)

func CheckTransports(ts []ChannelTransport) ([]ChannelTransport, error) {
	out := make([]ChannelTransport, 0, len(ts))
	seen := map[string]bool{}
	for _, t := range ts {
		t.Type = strings.TrimSpace(t.Type)
		t.URL = strings.TrimSpace(t.URL)
		if _, ok := transportPriority[t.Type]; !ok {
			return nil, fmt.Errorf("транспорт %q нельзя выбрать для ноды", t.Type)
		}
		if seen[t.Type] {
			return nil, fmt.Errorf("транспорт %s выбран дважды", t.Type)
		}
		seen[t.Type] = true
		switch t.Type {
		case "mailru":
			t.URL = cleanLink(t.URL)
			if !mailruDocURL.MatchString(t.URL) {
				return nil, errors.New("нужна публичная ссылка Mail.ru вида https://cloud.mail.ru/public/…/…")
			}
		case "cupsonline":
			if !cupsRoomList.MatchString(t.URL) || len(t.URL) > 4096 {
				return nil, errors.New("неверный список комнат cups.online")
			}
		}
		out = append(out, t)
	}
	sort.SliceStable(out, func(i, j int) bool { return transportPriority[out[i].Type] > transportPriority[out[j].Type] })
	return out, nil
}

func cleanLink(u string) string {
	if i := strings.IndexAny(u, "?#"); i >= 0 {
		u = u[:i]
	}
	return strings.TrimRight(u, "/")
}

// TransportURL returns the URL of the carrier of that type, "" if the
// channel has none.
func TransportURL(ts []ChannelTransport, typ string) string {
	for _, t := range ts {
		if t.Type == typ {
			return t.URL
		}
	}
	return ""
}

// SessionContext is the encryption context both sides of the channel
// derive, by the core's one rule (transport.KDFContexts): the
// highest-priority document, cups.online aside (its rooms are no
// document). node-install.sh's session_context picks the same.
func SessionContext(ts []ChannelTransport) string {
	sources := make([]transport.ContextSource, 0, len(ts))
	for _, t := range ts {
		sources = append(sources, transport.ContextSource{Type: t.Type, URL: t.URL, Priority: transportPriority[t.Type]})
	}
	context, _ := transport.KDFContexts("", "", sources)
	return context
}

func ShareLink(name, key, host string, port int, ts []ChannelTransport) (string, error) {
	ts, err := CheckTransports(ts)
	if err != nil {
		return "", err
	}
	if len(ts) == 0 {
		return "", errors.New("выберите хотя бы один транспорт: mailru или cupsonline")
	}
	c := share.Config{Name: name, Negotiate: true, Secret: key, Context: SessionContext(ts)}
	for _, t := range ts {
		c.Transports = append(c.Transports, share.Transport{Type: t.Type, URL: t.URL, Priority: transportPriority[t.Type]})
	}
	return share.MakeLink(c)
}

// transportLines is the carriers' part of node-install.sh's config.
func transportLines(ts []ChannelTransport) string {
	var b strings.Builder
	for _, t := range ts {
		b.WriteString(t.Type + "=" + t.URL + "\n")
	}
	return b.String()
}
