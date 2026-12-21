package traderspost

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestNewClientIgnoresTheAddressVariablesAndNewClientFromEnvReadsThem(t *testing.T) {
	var hits []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits = append(hits, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(accountJSON))
	}))
	t.Cleanup(server.Close)
	t.Setenv(TokenEnvironmentVariable, "from-env")
	t.Setenv(BaseURLEnvironmentVariable, server.URL)
	t.Setenv(GatewayURLEnvironmentVariable, "wss://relay.test:8443")

	// The plain constructor keeps production: the variable cannot send a token elsewhere.
	plain, err := NewClient(WithHTTPClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "api.traderspost.io" {
			t.Errorf("the plain constructor must ignore %s, it sent to %s", BaseURLEnvironmentVariable, r.URL.Host)
		}
		return nil, errors.New("stop")
	})}))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = plain.Account.Get(context.Background())
	if shared := plain.Streaming.(*sharedStreaming); shared.gateway != "" {
		t.Fatalf("the plain constructor ignores the gateway variable: %q", shared.gateway)
	}

	fromEnv, err := NewClientFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fromEnv.Account.Get(context.Background()); err != nil || len(hits) != 1 {
		t.Fatalf("the helper reads the base URL: %v %v", err, hits)
	}
	if shared := fromEnv.Streaming.(*sharedStreaming); shared.gateway != "wss://relay.test:8443" {
		t.Fatalf("the helper reads the gateway: %q", shared.gateway)
	}

	// An option wins over its variable, and an empty variable is not set.
	t.Setenv(BaseURLEnvironmentVariable, "")
	t.Setenv(GatewayURLEnvironmentVariable, "")
	explicit, err := NewClientFromEnv(WithBaseURL(server.URL), WithGatewayURL("wss://mine.test"))
	if err != nil {
		t.Fatal(err)
	}
	if shared := explicit.Streaming.(*sharedStreaming); shared.gateway != "wss://mine.test" {
		t.Fatalf("the option is used: %q", shared.gateway)
	}
	if _, err := explicit.Account.Get(context.Background()); err != nil || len(hits) != 2 {
		t.Fatalf("the option is the address when the variable is empty: %v %v", err, hits)
	}
	t.Setenv(BaseURLEnvironmentVariable, "http://unused.invalid")
	winner, err := NewClientFromEnv(WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := winner.Account.Get(context.Background()); err != nil || len(hits) != 3 {
		t.Fatalf("the option beats the variable: %v %v", err, hits)
	}
}

func TestAStreamOfAClientGoesToTheGatewayOfTheClient(t *testing.T) {
	client, err := NewClient(WithToken("t"), WithGatewayURL("wss://relay.test:8443"))
	if err != nil {
		t.Fatal(err)
	}
	stream := NewStream(client.Streaming, MarketStream)
	if stream.gateway == nil || stream.gateway.Host != "relay.test:8443" {
		t.Fatalf("the stream takes the gateway of the client: %+v", stream.gateway)
	}
	own := NewStream(client.Streaming, MarketStream, WithStreamGatewayURL("wss://own.test"))
	if own.gateway == nil || own.gateway.Host != "own.test" {
		t.Fatalf("the gateway of the stream wins: %+v", own.gateway)
	}
}

// throwawayCA makes a CA and a certificate for 127.0.0.1 signed by it, and writes the CA to a PEM file.
func throwawayCA(t *testing.T) (caFile string, serverCert tls.Certificate) {
	t.Helper()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "throwaway dev CA"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	leafKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	leafTemplate := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "127.0.0.1"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caFile = filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return caFile, tls.Certificate{Certificate: [][]byte{leafDER}, PrivateKey: leafKey}
}

// TestAPrivateCAIsTrustedByTheRESTCallsAndTheStreamSocket serves the API and the gateway over TLS with a certificate of a CA made in the test:
// the client trusts it with WithCABundle, for the REST calls and for the socket of a stream made from client.Streaming; without the option
// both fail the certificate check.
func TestAPrivateCAIsTrustedByTheRESTCallsAndTheStreamSocket(t *testing.T) {
	caFile, certificate := throwawayCA(t)
	var server *httptest.Server
	server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/stream/"):
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"traderspost.v1"}})
			if err != nil {
				return
			}
			defer conn.CloseNow()
			hello(r.Context(), conn, time.Hour)
			<-r.Context().Done()
		case r.Method == http.MethodPost:
			endpoint := func(kind string) map[string]any {
				return map[string]any{"url": "wss://" + server.Listener.Addr().String() + "/stream/" + kind, "ticket": "ticket"}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"subprotocol": "traderspost.v1", "accounts": []any{}, "endpoints": map[string]any{"market": endpoint("market"), "trading": endpoint("trading")}, "limits": map[string]any{"max_connections": 1, "max_subscriptions": 1, "max_symbols": 1, "max_message_bytes": 1}})
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(accountJSON))
		}
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{certificate}}
	server.StartTLS()
	t.Cleanup(server.Close)

	untrusting, err := NewClient(WithToken("t"), WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := untrusting.Account.Get(context.Background()); !IsConnection(err) || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("without the CA the certificate is refused: %v", err)
	}

	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL), WithCABundle(caFile))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Account.Get(context.Background()); err != nil {
		t.Fatalf("the REST calls trust the CA: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream := NewStream(client.Streaming, MarketStream)
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			t.Fatalf("the socket trusts the CA: %v", err)
		}
		if message.StreamType() == "hello" {
			return
		}
	}
	t.Fatal("no hello arrived")
}

func TestACABundleThatCannotWorkIsAConfigurationError(t *testing.T) {
	empty := filepath.Join(t.TempDir(), "empty.pem")
	if err := os.WriteFile(empty, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, path := range map[string]string{"missing": filepath.Join(t.TempDir(), "none.pem"), "empty": empty} {
		_, err := NewClient(WithToken("t"), WithCABundle(path))
		if !errors.Is(err, ErrConfiguration) {
			t.Errorf("%s: want a configuration error, got %v", name, err)
		}
	}
	_, err := NewClient(WithToken("t"), WithHTTPClient(&http.Client{Transport: roundTripFunc(nil)}), WithCABundle(empty))
	if !errors.Is(err, ErrConfiguration) {
		t.Errorf("another transport than *http.Transport: want a configuration error, got %v", err)
	}
	if _, err := NewClient(); !errors.Is(err, ErrConfiguration) || !errors.Is(err, ErrMissingToken) {
		t.Errorf("a missing token is a configuration error that is also ErrMissingToken: %v", err)
	}
}
