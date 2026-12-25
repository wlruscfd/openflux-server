package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	_ "github.com/wlynxg/anet"

	"github.com/p1neappleXpress/OpenFlux/nodetunnel"
	"github.com/p1neappleXpress/OpenFlux/socks5"
	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/transport/ktalk"
	"github.com/p1neappleXpress/OpenFlux/transport/script"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

func main() {
	kind := flag.String("transport", "js", "go | js")
	room := flag.String("room", "", "")
	flux := flag.String("flux", "", "")
	pubHex := flag.String("pubkey", "", "")
	socksAddr := flag.String("socks", "127.0.0.1:11080", "")
	debug := flag.Bool("debug", false, "")
	flag.Parse()
	if *debug {
		utils.SetDebug(true)
		utils.SetVerbose(true)
	}
	if strings.TrimSpace(*room) == "" {
		log.Fatal("-room is required")
	}
	cfg := transport.DefaultConfig()
	var carrier transport.Transport
	switch strings.ToLower(*kind) {
	case "go":
		carrier = ktalk.NewTransport(*room, nil, cfg)
	case "js":
		if *flux == "" || *pubHex == "" {
			log.Fatal("-flux and -pubkey are required for js")
		}
		pub, err := script.DecodePublicKeyHex(strings.TrimSpace(*pubHex))
		if err != nil {
			log.Fatal(err)
		}
		st, err := script.New("ktalk", *flux, pub, *room, nil, cfg)
		if err != nil {
			log.Fatal(err)
		}
		carrier = st
	default:
		log.Fatal("unknown -transport")
	}
	trans := transport.NewBatchedTransport(carrier)
	if err := trans.Start(); err != nil {
		log.Fatal(err)
	}
	tun := nodetunnel.NewTCPTunnel(trans, false)
	tun.TuneFor("ktalk")
	server := socks5.NewSOCKS5Server(*socksAddr, tun)
	go func() {
		if err := server.Start(); err != nil {
			fmt.Fprintln(os.Stderr, "socks5:", err)
		}
	}()
	log.Printf("ktalkclient (%s) SOCKS5 on %s", strings.ToLower(*kind), *socksAddr)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	_ = server.Close()
	_ = trans.Stop()
	tun.Close()
	time.Sleep(100 * time.Millisecond)
}
