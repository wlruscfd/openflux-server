package main

import (
	"context"
	"crypto/rand"
	"crypto/x509"
	"flag"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/pion/turn/v5"

	"github.com/p1neappleXpress/OpenFlux/transport/okturn"
)

func main() {
	link := flag.String("link", "", "ok.ru joincall link or hash")
	peer := flag.String("peer", "", "UDP peer host:port to reach through the relay")
	count := flag.Int("count", 3, "datagrams to send")
	timeout := flag.Duration("timeout", 25*time.Second, "per-datagram timeout")
	authToken := flag.String("auth", "", "authorized OK auth_token")
	cookies := flag.String("cookies", "", "OK Cookie header")
	flag.Parse()

	if *link == "" || *peer == "" {
		fmt.Fprintln(os.Stderr, "usage: okprobe -link <ok link> -peer <host:port>")
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	roots, _ := x509.SystemCertPool()
	creds, err := okturn.FetchWith(ctx, *link, okturn.Options{RootCAs: roots, AuthToken: *authToken, Cookies: *cookies})
	if err != nil {
		fmt.Fprintf(os.Stderr, "fetch credentials: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("username=%s urls=%v endpoint=%s\n", creds.Username, creds.URLs, creds.Endpoint)
	if len(creds.URLs) == 0 {
		fmt.Fprintln(os.Stderr, "no turn urls")
		os.Exit(1)
	}

	peerAddr, err := net.ResolveUDPAddr("udp4", *peer)
	if err != nil {
		fmt.Fprintf(os.Stderr, "resolve peer: %v\n", err)
		os.Exit(1)
	}

	ok := 0
	for _, raw := range creds.URLs {
		addr := turnAddr(raw)
		if addr == "" {
			continue
		}
		rtt, err := probeOne(addr, creds.Username, creds.Password, peerAddr, *count, *timeout)
		if err != nil {
			fmt.Printf("%s: FAIL %v\n", addr, err)
			continue
		}
		fmt.Printf("%s: OK rtt=%v\n", addr, rtt)
		ok++
	}
	if ok == 0 {
		fmt.Fprintln(os.Stderr, "no turn server replied")
		os.Exit(1)
	}
}

func turnAddr(raw string) string {
	s := strings.TrimSpace(raw)
	if i := strings.IndexByte(s, '?'); i >= 0 {
		s = s[:i]
	}
	if strings.HasPrefix(s, "turn:") {
		return strings.TrimPrefix(s, "turn:")
	}
	return ""
}

func probeOne(serverAddr, user, pass string, peer *net.UDPAddr, count int, timeout time.Duration) (time.Duration, error) {
	socket, err := net.ListenPacket("udp4", ":0")
	if err != nil {
		return 0, err
	}
	defer socket.Close()

	client, err := turn.NewClient(&turn.ClientConfig{
		TURNServerAddr: serverAddr,
		Username:       user,
		Password:       pass,
		Conn:           socket,
	})
	if err != nil {
		return 0, err
	}
	defer client.Close()
	if err := client.Listen(); err != nil {
		return 0, err
	}
	alloc, err := client.Allocate()
	if err != nil {
		return 0, err
	}
	defer alloc.Close()
	fmt.Printf("%s: relay=%s\n", serverAddr, alloc.LocalAddr())

	var best time.Duration
	for i := 0; i < count; i++ {
		payload := make([]byte, 32)
		_, _ = rand.Read(payload)
		start := time.Now()
		if _, err := alloc.WriteTo(payload, peer); err != nil {
			return 0, fmt.Errorf("write: %w", err)
		}
		_ = alloc.SetReadDeadline(time.Now().Add(timeout))
		buf := make([]byte, 2048)
		n, from, err := alloc.ReadFrom(buf)
		if err != nil {
			return 0, fmt.Errorf("read: %w", err)
		}
		if n != len(payload) {
			return 0, fmt.Errorf("echo size %d, want %d (from %s)", n, len(payload), from)
		}
		d := time.Since(start)
		if best == 0 || d < best {
			best = d
		}
		fmt.Printf("  datagram %d: %d bytes back in %v from %s\n", i+1, n, d, from)
	}
	return best, nil
}
