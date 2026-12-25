package yandex

import (
	"github.com/p1neappleXpress/OpenFlux/transport/internal/rtcnet"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"

	otransport "github.com/p1neappleXpress/OpenFlux/transport"
)

// Every WebRTC socket must be exempt from an Android VpnService tunnel that includes this process.
func telemostSettingEngine() webrtc.SettingEngine {
	var se webrtc.SettingEngine
	if n, err := rtcnet.New(); err == nil {
		se.SetNet(n)
	}
	return se
}

func telemostHTTPClient() *http.Client {
	return &http.Client{Timeout: 15 * time.Second, Transport: otransport.ProtectedHTTPTransport()}
}

func telemostWSDialer() *websocket.Dialer {
	return &websocket.Dialer{
		NetDialContext:   otransport.DialContext,
		HandshakeTimeout: 45 * time.Second,
	}
}
