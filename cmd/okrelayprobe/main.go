package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/okrelay"
)

func main() {
	mode := flag.String("mode", "", "listen or client")
	addr := flag.String("addr", "", "listen address (listen) or relay host:port (client)")
	link := flag.String("link", "", "ok.ru joincall link (client)")
	secret := flag.String("secret", "okrelay-test-secret", "shared secret")
	timeout := flag.Duration("timeout", 45*time.Second, "overall timeout")
	flag.Parse()

	switch *mode {
	case "listen":
		runListen(*addr, *secret)
	case "client":
		runClient(*link, *addr, *secret, *timeout)
	default:
		fmt.Fprintln(os.Stderr, "usage: -mode listen|client")
		os.Exit(2)
	}
}

func runListen(addr, secret string) {
	l := okrelay.NewListener(addr, secret, transport.DefaultConfig())
	l.Receive(func(b []byte) {
		fmt.Printf("recv %d bytes: %q\n", len(b), string(b))
		if err := l.Send(b); err != nil {
			fmt.Printf("echo failed: %v\n", err)
		}
	})
	if err := l.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "listen: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("listening on %s relay=%s\n", addr, l.LocalAddr())
	select {}
}

func runClient(link, relay, secret string, timeout time.Duration) {
	c := okrelay.NewClient(link, relay, secret, transport.DefaultConfig())
	got := make(chan []byte, 1)
	c.Receive(func(b []byte) { got <- append([]byte(nil), b...) })
	if err := c.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "client: %v\n", err)
		os.Exit(1)
	}
	defer c.Stop()

	deadline := time.Now().Add(timeout)
	for !c.IsConnected() {
		if time.Now().After(deadline) {
			fmt.Fprintln(os.Stderr, "not connected in time")
			os.Exit(1)
		}
		time.Sleep(50 * time.Millisecond)
	}
	fmt.Println("connected")
	start := time.Now()
	if err := c.Send([]byte("ping-through-okrelay")); err != nil {
		fmt.Fprintf(os.Stderr, "send: %v\n", err)
		os.Exit(1)
	}
	select {
	case b := <-got:
		fmt.Printf("reply %q rtt=%v\n", string(b), time.Since(start))
	case <-time.After(10 * time.Second):
		fmt.Fprintln(os.Stderr, "no reply")
		os.Exit(1)
	}
}
