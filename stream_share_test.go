package traderspost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

var clockStart = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

// sessionServer answers POST /v1/streaming/sessions with a session whose tickets are m<n> and t<n> and end `life` after clockStart (no
// expires_at when life is 0), and counts the requests.
func sessionServer(t *testing.T, life time.Duration) (*Client, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		endpoint := func(kind string) map[string]any {
			e := map[string]any{"url": "wss://gateway.test/stream/" + kind, "ticket": fmt.Sprintf("%s%d", kind[:1], n)}
			if life > 0 {
				e["expires_at"] = clockStart.Add(life).Format(time.RFC3339)
			}
			return e
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"subprotocol": "traderspost.v1", "accounts": []any{},
			"endpoints": map[string]any{"market": endpoint("market"), "trading": endpoint("trading")},
			"limits":    map[string]any{"max_connections": 1, "max_subscriptions": 1, "max_symbols": 1, "max_message_bytes": 1},
		})
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	return client, &hits
}

// tickets records the ticket of every connection a dialer opens and answers a hello on a socket that then ends as `end` says.
type tickets struct {
	mu   sync.Mutex
	used []string
	end  error
	seen chan string
}

func (k *tickets) dialer(helloFirst bool) StreamOption {
	return WithStreamDialer(func(_ context.Context, _ string, options *websocket.DialOptions) (StreamConn, *http.Response, error) {
		ticket := options.HTTPHeader.Get("Authorization")[len("Bearer "):]
		k.mu.Lock()
		k.used = append(k.used, ticket)
		k.mu.Unlock()
		k.seen <- ticket
		return &scriptedConn{frames: []map[string]any{helloFrame()}, end: k.end}, nil, nil
	})
}

func (k *tickets) all() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]string(nil), k.used...)
}

func drain(stream *Stream, ctx context.Context) {
	for range stream.Messages(ctx) {
	}
}

func options(clock StreamClock, k *tickets) []StreamOption {
	return []StreamOption{noJitter, WithStreamClock(clock), WithStreamTimings(time.Hour, time.Hour, time.Minute), k.dialer(true)}
}

func TestTheMarketAndTheTradingStreamOfAClientShareOneSessionRequestAndEachTicketIsUsedOnce(t *testing.T) {
	client, hits := sessionServer(t, time.Minute)
	k := &tickets{seen: make(chan string, 8)}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	clock := &instantClock{}
	market := NewStream(client.Streaming, MarketStream, options(clock, k)...)
	trading := NewStream(client.Streaming, TradingStream, options(clock, k)...)
	go drain(market, ctx)
	go drain(trading, ctx)

	got := map[string]bool{<-k.seen: true, <-k.seen: true}
	cancel()
	if hits.Load() != 1 || !got["m1"] || !got["t1"] {
		t.Fatalf("want one session request and its two tickets, one for each endpoint: %d requests, tickets %v", hits.Load(), k.all())
	}
}

func TestAReconnectOfOneEndpointOpensItsOwnNewSessionAndNoTicketIsUsedTwice(t *testing.T) {
	client, hits := sessionServer(t, time.Minute)
	k := &tickets{seen: make(chan string, 8), end: websocket.CloseError{Code: websocket.StatusNormalClosure}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	market := NewStream(client.Streaming, MarketStream, options(&instantClock{}, k)...)
	go drain(market, ctx)
	// The trading stream never starts, so its ticket of the first session stays unused: the reconnect must not take it for the market.
	first, second := <-k.seen, <-k.seen
	cancel()
	if first != "m1" || second != "m2" || hits.Load() < 2 {
		t.Fatalf("want the market ticket of a new session after the reconnect, got %s then %s after %d requests", first, second, hits.Load())
	}
	seen := map[string]bool{}
	for _, ticket := range k.all() {
		if seen[ticket] {
			t.Fatalf("ticket %s was used twice: %v", ticket, k.all())
		}
		seen[ticket] = true
	}
}

func TestASessionIsNotSharedWhenItHasNoExpiryWhenTheTicketIsAboutToEndOrWhenTheOtherStreamComesLate(t *testing.T) {
	cases := map[string]struct {
		life  time.Duration
		later time.Duration
	}{
		"no expires_at":             {0, 0},
		"a ticket with 5 s left":    {5 * time.Second, 0},
		"the other asks after 11 s": {time.Minute, 11 * time.Second},
	}
	for name, c := range cases {
		client, hits := sessionServer(t, c.life)
		k := &tickets{seen: make(chan string, 8)}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		go drain(NewStream(client.Streaming, MarketStream, options(&instantClock{}, k)...), ctx)
		<-k.seen
		go drain(NewStream(client.Streaming, TradingStream, options(&instantClock{from: clockStart.Add(c.later)}, k)...), ctx)
		<-k.seen
		cancel()
		if hits.Load() != 2 {
			t.Errorf("%s: want a session request of its own for each stream, got %d", name, hits.Load())
		}
	}
}

type countingSessions struct {
	calls atomic.Int32
	fail  atomic.Bool
}

func (c *countingSessions) Open(context.Context, *CreateStreamingSessionInput, ...CallOption) (*StreamingSession, error) {
	c.calls.Add(1)
	if c.fail.Load() {
		return nil, &Error{kind: ErrServer, StatusCode: 503}
	}
	end := clockStart.Add(time.Minute)
	return &StreamingSession{Endpoints: StreamingEndpoints{Market: &StreamingEndpoint{Ticket: "m", ExpiresAt: end}, Trading: &StreamingEndpoint{Ticket: "t", ExpiresAt: end}}}, nil
}

func TestAFailedSessionRequestIsNotKeptAndAnEndpointTakesItsTicketOnlyOnce(t *testing.T) {
	api := &countingSessions{}
	sessions := &sharedStreaming{StreamingAPI: openOnly{api}}
	ctx := context.Background()

	api.fail.Store(true)
	if _, err := sessions.openFor(ctx, MarketStream, at(clockStart)); err == nil {
		t.Fatal("want the failure")
	}
	api.fail.Store(false)
	if _, err := sessions.openFor(ctx, TradingStream, at(clockStart)); err != nil || api.calls.Load() != 2 {
		t.Fatalf("a failed request must not be kept: %v after %d calls", err, api.calls.Load())
	}
	if _, err := sessions.openFor(ctx, MarketStream, at(clockStart.Add(time.Second))); err != nil || api.calls.Load() != 2 {
		t.Fatalf("the market ticket of the same session is taken once: %v after %d calls", err, api.calls.Load())
	}
	if _, err := sessions.openFor(ctx, MarketStream, at(clockStart.Add(2*time.Second))); err != nil || api.calls.Load() != 3 {
		t.Fatalf("a second take of the same ticket must open a new session: %v after %d calls", err, api.calls.Load())
	}
}

func TestStreamsStartingTogetherMakeOneSessionRequest(t *testing.T) {
	api := &countingSessions{}
	sessions := &sharedStreaming{StreamingAPI: openOnly{api}}
	var wg sync.WaitGroup
	for _, endpoint := range []StreamEndpoint{MarketStream, TradingStream} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := sessions.openFor(context.Background(), endpoint, at(clockStart)); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if api.calls.Load() != 1 {
		t.Fatalf("want one request for two streams that start together, got %d", api.calls.Load())
	}
}

// openOnly is a StreamingAPI that is only its Open.
type openOnly struct{ sessions StreamSessions }

func (o openOnly) Open(ctx context.Context, body *CreateStreamingSessionInput, _ ...CallOption) (*StreamingSession, error) {
	return o.sessions.Open(ctx, body)
}

// refusals runs a stream whose handshake answers the statuses in turn (0 is a connection that reaches hello and then closes, -1 one that
// stays up) and answers how many handshakes were made and how the stream ended.
func refusals(t *testing.T, script ...int) (int, error) {
	t.Helper()
	var dials atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := NewStream(sessionsWithURL(), MarketStream, noJitter, WithStreamClock(&instantClock{}), WithStreamTimings(time.Hour, time.Hour, time.Minute),
		WithStreamDialer(func(context.Context, string, *websocket.DialOptions) (StreamConn, *http.Response, error) {
			n := int(dials.Add(1))
			if n > len(script) {
				cancel() // the script is over: the stream was still going
				return nil, nil, context.Canceled
			}
			switch status := script[n-1]; {
			case status == 0:
				return &scriptedConn{frames: []map[string]any{helloFrame()}, end: websocket.CloseError{Code: websocket.StatusNormalClosure}}, nil, nil
			default:
				return nil, &http.Response{StatusCode: status, Header: http.Header{}}, errors.New("refused")
			}
		}))
	var end error
	for message, err := range stream.Messages(ctx) {
		if ended, ok := message.(*EndedMessage); ok {
			end = ended.Err
		}
		_ = err
	}
	return int(dials.Load()), end
}

func TestAHandshakeRefusalOfA401GetsOneRetryAndEveryOther4xxButTwoEndsTheStream(t *testing.T) {
	stops := func(dials int, err error) bool { return errors.Is(err, ErrStreamAccessRemoved) && dials >= 1 }
	if dials, err := refusals(t, 401, 401, 200); dials != 2 || !stops(dials, err) {
		t.Errorf("two 401 in a row end the stream after the second: %d handshakes, %v", dials, err)
	}
	if dials, err := refusals(t, 401, 0, 401, 0, 401); dials <= 3 || errors.Is(err, ErrStreamAccessRemoved) {
		t.Errorf("a connection that reached hello resets the count of 401: %d handshakes, %v", dials, err)
	}
	if dials, err := refusals(t, 401, 503, 401); dials != 3 || !errors.Is(err, ErrStreamAccessRemoved) {
		t.Errorf("a 401, a 503 and a 401 end the stream (no hello in between): %d handshakes, %v", dials, err)
	}
	for _, status := range []int{400, 403, 404, 410, 422} {
		if dials, err := refusals(t, status, 0, 0); dials != 1 || err == nil {
			t.Errorf("%d: a refusal that a repeat cannot fix ends the stream at once: %d handshakes, %v", status, dials, err)
		}
	}
	for _, status := range []int{408, 429, 502, 503} {
		if dials, _ := refusals(t, status, status); dials < 3 {
			t.Errorf("%d: is waited out and tried again, got %d handshakes", status, dials)
		}
	}
}

// at is a clock stopped at t.
func at(t time.Time) func() time.Time { return func() time.Time { return t } }

func TestTheReconnectingMessageAfterA401HandshakeSaysItWasAuthentication(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var dials atomic.Int32
	stream := NewStream(sessionsWithURL(), MarketStream, noJitter, WithStreamClock(&instantClock{}), WithStreamTimings(time.Hour, time.Hour, time.Minute),
		WithStreamDialer(func(context.Context, string, *websocket.DialOptions) (StreamConn, *http.Response, error) {
			if dials.Add(1) > 1 {
				cancel()
				return nil, nil, context.Canceled
			}
			return nil, &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{"Retry-After": {"9"}}}, errors.New("refused")
		}))
	var reconnecting *ReconnectingMessage
	for message := range stream.Messages(ctx) {
		if m, ok := message.(*ReconnectingMessage); ok && reconnecting == nil {
			reconnecting = m
		}
	}
	var failure *Error
	if reconnecting == nil || !errors.Is(reconnecting.Err, ErrAuthentication) || !errors.As(reconnecting.Err, &failure) || failure.StatusCode != 401 || failure.RetryAfter != 9*time.Second {
		t.Fatalf("want an authentication error, got %+v", reconnecting)
	}
	if !errors.Is(reconnecting.Err, ErrStreamAccessRemoved) || reconnecting.Wait < 9*time.Second {
		t.Errorf("got %v after %v", reconnecting.Err, reconnecting.Wait)
	}
}
