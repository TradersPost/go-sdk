package traderspost

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// dropsTheSecondRequest answers the first request of a connection, then reads the next one and closes without a word: what a server or a
// load balancer that ends an idle connection while a request is on its way does. Later connections are answered.
func dropsTheSecondRequest(t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	received := &atomic.Int32{}
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer connection.Close()
				reader := bufio.NewReader(connection)
				for {
					request, err := http.ReadRequest(reader)
					if err != nil {
						return
					}
					_, _ = io.Copy(io.Discard, request.Body)
					if received.Add(1) == 2 {
						return
					}
					_, _ = io.WriteString(connection, "HTTP/1.1 500 Internal Server Error\r\nContent-Type: application/problem+json\r\nContent-Length: 2\r\n\r\n{}")
				}
			}()
		}
	}()
	return "http://" + listener.Addr().String(), received
}

// net/http sends a request with an Idempotency-Key again by itself when a reused connection dies before the answer. The client never does.
func TestAWriteOnAReusedConnectionThatDiesIsNotSentAgain(t *testing.T) {
	writes := map[string]func(*Client) error{
		"with a body": func(c *Client) error {
			_, err := c.Orders.Create(context.Background(), "acc-1", CreateOrderInput{Symbol: "AAPL", Side: OrderSideBuy}, nil)
			return err
		},
		"without a body": func(c *Client) error {
			_, err := c.Orders.Cancel(context.Background(), "acc-1", "order-1", nil)
			return err
		},
	}
	for name, write := range writes {
		address, received := dropsTheSecondRequest(t)
		client, err := NewClient(WithToken("t"), WithBaseURL(address))
		if err != nil {
			t.Fatal(err)
		}
		_ = write(client)
		err = write(client)
		if received.Load() != 2 || !IsOutcomeUnknown(err) || IsRetryable(err) {
			t.Errorf("%s: two calls sent %d requests (unknown %v): %v", name, received.Load(), IsOutcomeUnknown(err), err)
		}
	}
}

// A TLS failure after the request was written says nothing about what the server did with it.
func TestATLSFailureAfterTheRequestWasSentIsAnUnknownOutcome(t *testing.T) {
	certificate := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(certificate.Close)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			raw, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer raw.Close()
				secure := tls.Server(raw, &tls.Config{Certificates: certificate.TLS.Certificates})
				request, err := http.ReadRequest(bufio.NewReader(secure))
				if err != nil {
					return
				}
				_, _ = io.Copy(io.Discard, request.Body)
				// Not a TLS record: the client fails with "tls: bad record" while it waits for the answer.
				_, _ = io.WriteString(raw, "not a tls record at all")
			}()
		}
	}()
	bundle := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(WithToken("t"), WithBaseURL("https://"+listener.Addr().String()), WithCABundle(bundle))
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Strategies.Enable(context.Background(), "strat-1", nil)
	if err == nil || IsRetryable(err) || !IsOutcomeUnknown(err) {
		t.Fatalf("retryable %v unknown %v: %v", IsRetryable(err), IsOutcomeUnknown(err), err)
	}
}
