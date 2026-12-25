package registry

import (
	"testing"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

func TestBatchedConferenceKeepsFixedBatchWrapper(t *testing.T) {
	t.Setenv("OPENFLUX_DION_MODULE", "")
	for _, typ := range []string{"ktalk", "dion"} {
		for _, exit := range []bool{false, true} {
			tr, err := NewBatchedConference(typ, "https://example.test/room", Options{Base: transport.DefaultConfig(), IsExit: exit})
			if err != nil {
				t.Fatalf("%s exit=%v: %v", typ, exit, err)
			}
			if _, ok := tr.(*transport.BatchedTransport); !ok {
				t.Fatalf("%s exit=%v built %T, want *transport.BatchedTransport", typ, exit, tr)
			}
		}
	}
}
