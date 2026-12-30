package transport_test

import (
	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/cupsonline"
	"github.com/p1neappleXpress/OpenFlux/transport/mailru"
)

var (
	_ transport.CookieExchanger = (*mailru.MailruDocsTransport)(nil)
	_ transport.CookieExchanger = (*cupsonline.CupsonlineTransport)(nil)
)
