package mobile

import (
	"testing"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

type blockingStopTransport struct {
	transport.Transport
	unblock chan struct{}
}

func (b *blockingStopTransport) Stop() error {
	<-b.unblock
	return nil
}

func TestStopTransportBoundedReturnsWhenStopBlocks(t *testing.T) {
	tr := &blockingStopTransport{unblock: make(chan struct{})}
	defer close(tr.unblock)
	start := time.Now()
	stopTransportBounded(tr, 80*time.Millisecond)
	elapsed := time.Since(start)
	if elapsed < 60*time.Millisecond {
		t.Fatalf("returned before the timeout: %s", elapsed)
	}
	if elapsed > 1500*time.Millisecond {
		t.Fatalf("stopTransportBounded waited too long: %s", elapsed)
	}
}

func TestStopTransportBoundedReturnsAfterStopCompletes(t *testing.T) {
	tr := &blockingStopTransport{unblock: make(chan struct{})}
	close(tr.unblock)
	start := time.Now()
	stopTransportBounded(tr, 5*time.Second)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("bounded stop waited on a finished transport: %s", elapsed)
	}
}
