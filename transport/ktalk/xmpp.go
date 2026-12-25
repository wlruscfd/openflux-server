package ktalk

import "strings"

func openingTag(elem string) string {
	if i := strings.IndexByte(elem, '>'); i >= 0 {
		return elem[:i+1]
	}
	return elem
}

func elementAttr(elem, name string) string {
	tag := openingTag(elem)
	for _, q := range []string{"\"", "'"} {
		marker := name + "=" + q
		if i := strings.Index(tag, marker); i >= 0 {
			v := tag[i+len(marker):]
			if j := strings.Index(v, q); j >= 0 {
				return v[:j]
			}
		}
	}
	return ""
}

func elementText(elem, name string) string {
	open := strings.Index(elem, "<"+name)
	if open < 0 {
		return ""
	}
	gt := strings.IndexByte(elem[open:], '>')
	if gt < 0 {
		return ""
	}
	start := open + gt + 1
	closeIdx := strings.Index(elem[start:], "</"+name+">")
	if closeIdx < 0 {
		return ""
	}
	return elem[start : start+closeIdx]
}

func xmlUnescape(s string) string {
	if !strings.Contains(s, "&") {
		return s
	}
	return strings.NewReplacer(
		"&lt;", "<", "&gt;", ">", "&quot;", "\"", "&apos;", "'", "&amp;", "&",
	).Replace(s)
}

func nextElement(buf string) (elem string, rest string, ok bool) {
	for {
		buf = strings.TrimLeft(buf, " \t\r\n")
		if buf == "" || buf[0] != '<' {
			return "", buf, false
		}
		name := ""
		if len(buf) > 1 && buf[1] != '/' && buf[1] != '?' && buf[1] != '!' {
			end := strings.IndexAny(buf, " \t\r\n/>")
			if end < 0 {
				return "", buf, false
			}
			name = buf[1:end]
		}
		if name == "" {
			gt := strings.IndexByte(buf, '>')
			if gt < 0 {
				return "", buf, false
			}
			buf = buf[gt+1:]
			continue
		}
		gt := strings.IndexByte(buf, '>')
		if gt < 0 {
			return "", buf, false
		}
		if buf[gt-1] == '/' {
			return buf[:gt+1], buf[gt+1:], true
		}
		closeTag := "</" + name + ">"
		closeIdx := strings.Index(buf[gt:], closeTag)
		if closeIdx < 0 {
			return "", buf, false
		}
		end := gt + closeIdx + len(closeTag)
		return buf[:end], buf[end:], true
	}
}

func openStanza(domain string) string {
	return "<open xmlns='urn:ietf:params:xml:ns:xmpp-framing' to='" + domain + "' version='1.0'/>"
}

func authStanza() string {
	return "<auth xmlns='urn:ietf:params:xml:ns:xmpp-sasl' mechanism='ANONYMOUS'/>"
}

func bindStanza(id string) string {
	return "<iq type='set' id='" + id + "'><bind xmlns='urn:ietf:params:xml:ns:xmpp-bind'/></iq>"
}

func presenceStanza(roomJID, nick string) string {
	return "<presence to='" + roomJID + "/" + nick + "'><x xmlns='http://jabber.org/protocol/muc'/></presence>"
}

func pingStanza(domain, id string) string {
	return "<iq type='get' id='" + id + "' to='" + domain + "'><ping xmlns='urn:xmpp:ping'/></iq>"
}

func groupchatStanza(roomJID, body string) string {
	return "<message to='" + roomJID + "' type='groupchat'><body>" + body + "</body></message>"
}
