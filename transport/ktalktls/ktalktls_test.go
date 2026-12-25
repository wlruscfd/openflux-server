package ktalktls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func loadPEMCert(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	block, _ := pem.Decode(b)
	if block == nil {
		t.Fatalf("decode %s: no block", path)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	return cert
}

func TestOfficialR46CrossCertificateChainsToOfficialR3(t *testing.T) {
	r3 := loadPEMCert(t, "testdata/globalsign-root-r3.pem")
	r46 := loadPEMCert(t, "testdata/globalsign-root-r46.pem")
	if err := rootR46Cross.CheckSignatureFrom(r3); err != nil {
		t.Fatalf("embedded cross certificate is not signed by official Root R3: %v", err)
	}
	if got := rootR46Cross.SerialNumber.Text(16); got != "75a8bad878f8af305f72dd1c1140df3a" {
		t.Fatalf("cross certificate serial = %s", got)
	}
	if string(rootR46Cross.RawSubjectPublicKeyInfo) != string(r46.RawSubjectPublicKeyInfo) {
		t.Fatal("cross certificate public key differs from official Root R46")
	}
	if rootR46Cross.Subject.String() != r46.Subject.String() {
		t.Fatalf("cross subject = %s, root R46 subject = %s", rootR46Cross.Subject, r46.Subject)
	}
	if rootR46Cross.Issuer.String() == rootR46Cross.Subject.String() {
		t.Fatal("cross certificate must not be self-issued")
	}
	roots := x509.NewCertPool()
	roots.AddCert(r3)
	at := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	if _, err := rootR46Cross.Verify(x509.VerifyOptions{Roots: roots, CurrentTime: at}); err != nil {
		t.Fatalf("cross certificate does not verify to official Root R3: %v", err)
	}
	cfg := ConfigForSystemRoots(roots)
	if cfg.InsecureSkipVerify {
		t.Fatal("InsecureSkipVerify must remain disabled")
	}
	if cfg.RootCAs == nil {
		t.Fatal("RootCAs must be set")
	}
}

func TestLiveHostWithAndroidRootStore(t *testing.T) {
	host := os.Getenv("OPENFLUX_TEST_KTALK_TLS_HOST")
	if host == "" {
		t.Skip("OPENFLUX_TEST_KTALK_TLS_HOST not set")
	}
	r3 := loadPEMCert(t, "testdata/globalsign-root-r3.pem")
	roots := x509.NewCertPool()
	roots.AddCert(r3)
	cfg := ConfigForSystemRoots(roots)
	cfg.ServerName = host
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 10 * time.Second}, "tcp", net.JoinHostPort(host, "443"), cfg)
	if err != nil {
		t.Fatalf("valid %s chain with Android-like R3 root pool: %v", host, err)
	}
	conn.Close()
	bad := ConfigForSystemRoots(roots)
	bad.ServerName = "wrong-name." + host
	if conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 10 * time.Second}, "tcp", net.JoinHostPort(host, "443"), bad); err == nil {
		conn.Close()
		t.Fatal("wrong hostname must be rejected")
	}
}

type testPKI struct {
	rootA     *x509.Certificate
	rootAKey  *ecdsa.PrivateKey
	rootB     *x509.Certificate
	rootBKey  *ecdsa.PrivateKey
	cross     *x509.Certificate
	serverTLS tls.Certificate
	otherTLS  tls.Certificate
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	return key
}

func issueCert(t *testing.T, tmpl, parent *x509.Certificate, pub *ecdsa.PublicKey, signer *ecdsa.PrivateKey) *x509.Certificate {
	t.Helper()
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, pub, signer)
	if err != nil {
		t.Fatalf("create certificate %s: %v", tmpl.Subject.CommonName, err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate %s: %v", tmpl.Subject.CommonName, err)
	}
	return cert
}

func rootTemplate(serial int64, cn string) *x509.Certificate {
	now := time.Now()
	return &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
}

func leafTemplate(serial int64) *x509.Certificate {
	now := time.Now()
	return &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "good.example"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		DNSNames:     []string{"good.example"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
}

func makeTestPKI(t *testing.T) testPKI {
	t.Helper()
	rootAKey := newKey(t)
	rootA := issueCert(t, rootTemplate(1, "Test Root A"), rootTemplate(1, "Test Root A"), &rootAKey.PublicKey, rootAKey)
	rootBKey := newKey(t)
	rootB := issueCert(t, rootTemplate(2, "Test Root B"), rootTemplate(2, "Test Root B"), &rootBKey.PublicKey, rootBKey)
	now := time.Now()
	cross := issueCert(t, &x509.Certificate{
		SerialNumber:          big.NewInt(3),
		Subject:               rootB.Subject,
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}, rootA, &rootBKey.PublicKey, rootAKey)
	interKey := newKey(t)
	inter := issueCert(t, &x509.Certificate{
		SerialNumber:          big.NewInt(4),
		Subject:               pkix.Name{CommonName: "Test R46 Intermediate"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
	}, rootB, &interKey.PublicKey, rootBKey)
	leafKey := newKey(t)
	leaf := issueCert(t, leafTemplate(5), inter, &leafKey.PublicKey, interKey)
	serverTLS := tls.Certificate{Certificate: [][]byte{leaf.Raw, inter.Raw}, PrivateKey: leafKey}
	otherRootKey := newKey(t)
	otherRoot := issueCert(t, rootTemplate(6, "Untrusted Root"), rootTemplate(6, "Untrusted Root"), &otherRootKey.PublicKey, otherRootKey)
	otherLeafKey := newKey(t)
	otherLeaf := issueCert(t, leafTemplate(7), otherRoot, &otherLeafKey.PublicKey, otherRootKey)
	otherTLS := tls.Certificate{Certificate: [][]byte{otherLeaf.Raw, otherRoot.Raw}, PrivateKey: otherLeafKey}
	return testPKI{rootA: rootA, rootAKey: rootAKey, rootB: rootB, rootBKey: rootBKey, cross: cross, serverTLS: serverTLS, otherTLS: otherTLS}
}

func startTLSServer(t *testing.T, cert tls.Certificate, handler http.Handler) string {
	t.Helper()
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ln := tls.NewListener(raw, &tls.Config{Certificates: []tls.Certificate{cert}})
	if handler == nil {
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "ok")
		})
	}
	srv := &http.Server{Handler: handler}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close(); _ = ln.Close() })
	return raw.Addr().String()
}

func TestCrossChainHTTPAndWebSocket(t *testing.T) {
	pki := makeTestPKI(t)
	systemRoots := x509.NewCertPool()
	systemRoots.AddCert(pki.rootA)
	cfg := configForRootsAndCross(systemRoots, pki.cross)
	addr := startTLSServer(t, pki.serverTLS, nil)

	client := &http.Client{Transport: &http.Transport{TLSClientConfig: cfg}}
	resp, err := client.Get("https://" + addr + "/")
	if err != nil {
		t.Fatalf("HTTPS with valid cross chain: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("HTTPS status=%d body=%q", resp.StatusCode, body)
	}

	badName := cfg.Clone()
	badName.ServerName = "wrong.example"
	badClient := &http.Client{Transport: &http.Transport{TLSClientConfig: badName}}
	if _, err := badClient.Get("https://" + addr + "/"); err == nil || !strings.Contains(err.Error(), "certificate is valid for") {
		t.Fatalf("wrong hostname must fail hostname verification, got %v", err)
	}

	otherAddr := startTLSServer(t, pki.otherTLS, nil)
	if _, err := client.Get("https://" + otherAddr + "/"); err == nil {
		t.Fatal("untrusted HTTPS certificate must be rejected")
	}

	untrustedBase := configForRootsAndCross(x509.NewCertPool(), pki.cross)
	untrustedClient := &http.Client{Transport: &http.Transport{TLSClientConfig: untrustedBase}}
	if _, err := untrustedClient.Get("https://" + addr + "/"); err == nil || !strings.Contains(err.Error(), "not trusted by system roots") {
		t.Fatalf("cross certificate without system root anchor must fail, got %v", err)
	}

	rootBOnly := x509.NewCertPool()
	rootBOnly.AddCert(pki.rootB)
	directClient := &http.Client{Transport: &http.Transport{TLSClientConfig: configForRootsAndCross(rootBOnly, pki.cross)}}
	if _, err := directClient.Get("https://" + addr + "/"); err != nil {
		t.Fatalf("system root R46 must remain valid without R3: %v", err)
	}

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	wsAddr := startTLSServer(t, pki.serverTLS, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		mt, msg, err := conn.ReadMessage()
		if err == nil {
			_ = conn.WriteMessage(mt, msg)
		}
	}))
	wsDialer := websocket.Dialer{TLSClientConfig: cfg}
	wsConn, _, err := wsDialer.Dial("wss://"+wsAddr+"/", nil)
	if err != nil {
		t.Fatalf("WebSocket with valid cross chain: %v", err)
	}
	if err := wsConn.WriteMessage(websocket.TextMessage, []byte("ping")); err != nil {
		t.Fatalf("ws write: %v", err)
	}
	_, msg, err := wsConn.ReadMessage()
	if err != nil || string(msg) != "ping" {
		t.Fatalf("ws echo msg=%q err=%v", msg, err)
	}
	wsConn.Close()

	badWS := websocket.Dialer{TLSClientConfig: badName}
	if _, _, err := badWS.Dial("wss://"+wsAddr+"/", nil); err == nil {
		t.Fatal("wrong hostname WebSocket must be rejected")
	}
	otherWS := websocket.Dialer{TLSClientConfig: cfg}
	if _, _, err := otherWS.Dial("wss://"+otherAddr+"/", nil); err == nil {
		t.Fatal("untrusted WebSocket certificate must be rejected")
	}
}
