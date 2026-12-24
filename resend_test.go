package traderspost

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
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

// net/http takes X-Idempotency-Key for the same leave to send a request again, so a caller cannot set it, and one that reaches the
// transport goes under a name net/http does not look up.
func TestACallersXIdempotencyKeyDoesNotLetAWriteBeSentAgain(t *testing.T) {
	for _, name := range []string{"X-Idempotency-Key", "x-idempotency-key"} {
		address, received := dropsTheSecondRequest(t)
		client, err := NewClient(WithToken("t"), WithBaseURL(address))
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			_, err = client.Orders.Create(context.Background(), "acc-1", CreateOrderInput{Symbol: "AAPL", Side: OrderSideBuy}, nil, WithHeaders(http.Header{name: {"mine"}}))
		}
		if !errors.Is(err, ErrInvalidArgument) || received.Load() != 0 {
			t.Errorf("%s: want it refused, %d requests sent: %v", name, received.Load(), err)
		}
	}

	request := httptest.NewRequest(http.MethodPost, "http://host.test/v1/orders", nil)
	request.Header.Set("X-Idempotency-Key", "mine")
	sent := onceOnly(request)
	if _, seen := sent.Header["X-Idempotency-Key"]; seen || len(sent.Header["x-idempotency-key"]) != 1 {
		t.Errorf("want the header under a name net/http does not look up, got %v", sent.Header)
	}
}

// goesAwayOnTheSecondRequest is an HTTP/2 server that answers one request and then says, with a GOAWAY, that it did not take the next.
func goesAwayOnTheSecondRequest(t *testing.T) string {
	t.Helper()
	certificate := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(certificate.Close)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		raw, err := listener.Accept()
		if err != nil {
			return
		}
		defer raw.Close()
		connection := tls.Server(raw, &tls.Config{Certificates: certificate.TLS.Certificates, NextProtos: []string{"h2"}})
		frame := func(kind, flags byte, stream uint32, payload []byte) {
			header := []byte{0, 0, byte(len(payload)), kind, flags, 0, 0, 0, 0}
			binary.BigEndian.PutUint32(header[5:], stream)
			_, _ = connection.Write(append(header, payload...))
		}
		if _, err := io.ReadFull(connection, make([]byte, 24)); err != nil { // the client preface
			return
		}
		frame(4, 0, 0, nil) // SETTINGS
		header := make([]byte, 9)
		for requests := 0; ; {
			if _, err := io.ReadFull(connection, header); err != nil {
				return
			}
			length := int64(header[0])<<16 | int64(header[1])<<8 | int64(header[2])
			if _, err := io.CopyN(io.Discard, connection, length); err != nil {
				return
			}
			kind, flags, stream := header[3], header[4], binary.BigEndian.Uint32(header[5:])
			if kind == 4 && flags&1 == 0 {
				frame(4, 1, 0, nil)
			}
			if (kind == 0 || kind == 1) && flags&1 == 1 { // END_STREAM: a whole request
				if requests++; requests == 2 {
					frame(7, 0, 0, []byte{0, 0, 0, 1, 0, 0, 0, 0}) // GOAWAY, last stream 1
					time.Sleep(20 * time.Millisecond)
					return
				}
				frame(1, 5, stream, []byte{0x88}) // :status 200, no body
			}
		}
	}()
	return listener.Addr().String()
}

// The HTTP/2 of net/http sends a write again after a GOAWAY. When no connection can be made for that, the write was still sent once.
func TestAWriteSentOnceStaysOfUnknownOutcomeWhenTheConnectionToSendItAgainFails(t *testing.T) {
	failures := map[string]error{
		"refused": &net.OpError{Op: "dial", Err: errors.New("connection refused")},
		"DNS":     &net.DNSError{Err: "no such host", Name: "api.example.com"},
		"TLS":     &tls.CertificateVerificationError{Err: errors.New("unknown authority")},
		"timeout": &net.OpError{Op: "dial", Err: os.ErrDeadlineExceeded},
	}
	for name, failure := range failures {
		address := goesAwayOnTheSecondRequest(t)
		var dials atomic.Int32
		base := defaultTransport().(*http.Transport)
		base.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
		base.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
			if dials.Add(1) > 1 {
				return nil, failure
			}
			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
		client, err := NewClient(WithToken("t"), WithBaseURL("https://api.example.com"), WithHTTPClient(&http.Client{Transport: base}))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = client.Account.Get(context.Background())
		_, err = client.Orders.Cancel(context.Background(), "acc-1", "order-1", nil)
		if dials.Load() < 2 || !IsOutcomeUnknown(err) || IsRetryable(err) {
			t.Errorf("%s: %d dials, unknown %v, retryable %v: %v", name, dials.Load(), IsOutcomeUnknown(err), IsRetryable(err), err)
		}
		base.CloseIdleConnections()
	}
}
