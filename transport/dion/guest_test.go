package dion

import (
	"strings"
	"testing"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

func TestDefaultGuestNameIsNeutral(t *testing.T) {
	tr := NewTransport("https://dion.vc/event/test", transport.DefaultConfig(), false)
	if strings.HasPrefix(tr.guestName, "oflx") || strings.Contains(tr.guestName, "OpenFlux") {
		t.Fatalf("default guest name leaks brand: %q", tr.guestName)
	}
	if !strings.HasPrefix(tr.guestName, "Гость ") || len(tr.guestName) != len("Гость ")+4 {
		t.Fatalf("default guest name = %q, want neutral Гость + 4 hex chars", tr.guestName)
	}
}

func TestProtocolIdentifiersRemainUnchanged(t *testing.T) {
	tr := NewTransport("https://dion.vc/event/test", transport.DefaultConfig(), false)
	if tr.guestName == "" || strings.Contains(tr.guestName, "oflx") {
		t.Fatalf("guest name = %q", tr.guestName)
	}
	if dcLabel != "oflx" {
		t.Fatalf("dcLabel = %q, want oflx", dcLabel)
	}
	if dcSignalPrefix != "OFD2:" {
		t.Fatalf("dcSignalPrefix = %q", dcSignalPrefix)
	}
}
