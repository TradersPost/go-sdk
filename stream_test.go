package traderspost

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// gateway is a fake of the TradersPost stream gateway: each connection runs a script.
type gateway struct {
	server  *httptest.Server
	conns   atomic.Int32
	mu      sync.Mutex
	headers []http.Header
	script  func(n int, conn *websocket.Conn, ctx context.Context)
	refuse  func(n int, w http.ResponseWriter) bool
}

func newGateway(t *testing.T, script func(n int, conn *websocket.Conn, ctx context.Context)) *gateway {
	t.Helper()
	g := &gateway{script: script}
	g.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(g.conns.Add(1))
		g.mu.Lock()
		g.headers = append(g.headers, r.Header.Clone())
		g.mu.Unlock()
		if g.refuse != nil && g.refuse(n, w) {
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"traderspost.v1"}})
		if err != nil {
			return
		}
		defer conn.CloseNow()
		g.script(n, conn, r.Context())
	}))
	t.Cleanup(g.server.Close)
	return g
}

func (g *gateway) header(n int) http.Header {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.headers[n-1]
}

func send(ctx context.Context, conn *websocket.Conn, message map[string]any) {
	encoded, _ := json.Marshal(message)
	_ = conn.Write(ctx, websocket.MessageText, encoded)
}

func hello(ctx context.Context, conn *websocket.Conn, expiresIn time.Duration) {
	send(ctx, conn, map[string]any{"type": "hello", "ts": time.Now().UTC().Format(time.RFC3339), "session_id": "ses_1", "expires_at": time.Now().Add(expiresIn).UTC().Format(time.RFC3339Nano), "heartbeat_interval_ms": 25000})
}

// readOps answers what the client sends until the connection ends, and records the ops.
func readOps(ctx context.Context, conn *websocket.Conn, ops chan<- map[string]any) {
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var command map[string]any
		_ = json.Unmarshal(data, &command)
		switch command["op"] {
		case "subscribe":
			send(ctx, conn, map[string]any{"type": "subscribed", "id": command["id"], "subscription_id": "sub_1", "channels": command["channels"], "accounts": []any{}, "ts": "2026-12-19T15:00:00Z"})
		case "ping":
			send(ctx, conn, map[string]any{"type": "pong", "id": command["id"], "ts": "2026-12-19T15:00:00Z"})
		case "reauthorize":
			send(ctx, conn, map[string]any{"type": "reauthorized", "id": command["id"], "expires_at": time.Now().Add(time.Hour).UTC().Format(time.RFC3339), "ts": "2026-12-19T15:00:00Z"})
		}
		// Recorded after the answer was sent, so whoever waits for an op may send what comes after the answer.
		select {
		case ops <- command:
		default:
		}
	}
}

type fakeSessions struct {
	url   string
	opens atomic.Int32
	err   error
}

func (f *fakeSessions) Open(_ context.Context, _ *CreateStreamingSessionInput, _ ...CallOption) (*StreamingSession, error) {
	n := f.opens.Add(1)
	if f.err != nil {
		return nil, f.err
	}
	endpoint := &StreamingEndpoint{Url: f.url, Ticket: "ticket-" + string(rune('0'+n))}
	return &StreamingSession{Subprotocol: "traderspost.v1", Endpoints: StreamingEndpoints{Market: endpoint, Trading: endpoint}}, nil
}

func wsURL(g *gateway) string { return "ws" + strings.TrimPrefix(g.server.URL, "http") }

// quiet is a clock that ends the waits of a reconnect at once (see instantClock) and timings that keep the heartbeat, the silence check and
// the renewal of a session out of the way: nothing of these tests depends on real elapsed time.
func quiet(clock *instantClock) []StreamOption {
	return []StreamOption{WithStreamClock(clock), WithStreamTimings(time.Hour, time.Hour, 3*time.Minute)}
}

func newQuiet() []StreamOption { return quiet(&instantClock{from: time.Now()}) }

var noJitter = WithStreamJitter(func() float64 { return 0 })

func collect(t *testing.T, stream *Stream, until func(StreamMessage) bool) ([]StreamMessage, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var seen []StreamMessage
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			return seen, err
		}
		switch message.(type) {
		case *ConnectingMessage, *ConnectedMessage, *EndedMessage:
			// the state of the stream is tested on its own, below
		default:
			seen = append(seen, message)
		}
		if until(message) {
			break
		}
	}
	return seen, nil
}

func isType(kind string) func(StreamMessage) bool {
	return func(m StreamMessage) bool { return m.StreamType() == kind }
}

func TestAStreamConnectsWithTheSubprotocolAndTheTicketAsABearerAndDeliversTypedMessages(t *testing.T) {
	ops := make(chan map[string]any, 16)
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		go readOps(ctx, conn, ops)
		<-ops
		send(ctx, conn, map[string]any{"type": "quote", "ts": "2026-12-19T15:00:00Z", "subscriptions": []string{"sub_1"}, "source": map[string]any{"connection_account_id": "acc-1", "mode": "paper", "broker_slug": "alpaca"}, "data": map[string]any{"symbol": "AAPL", "asset_class": "us_equity", "bid": "338.50", "ask": "338.75", "last": "338.6", "mark": nil, "quoted_at": "2026-12-19T15:00:00Z", "status": "realtime", "source": "alpaca"}})
		<-ctx.Done()
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, WithStreamSubscription(QuoteSubscription("AAPL")))
	seen, err := collect(t, stream, isType("quote"))
	if err != nil {
		t.Fatal(err)
	}
	if g.header(1).Get("Authorization") != "Bearer ticket-1" || !strings.Contains(g.header(1).Get("Sec-WebSocket-Protocol"), "traderspost.v1") {
		t.Fatalf("unexpected handshake headers %v", g.header(1))
	}
	if seen[0].StreamType() != "hello" || seen[1].StreamType() != "subscribed" {
		t.Fatalf("want hello then subscribed, got %v %v", seen[0].StreamType(), seen[1].StreamType())
	}
	quote := seen[2].(*QuoteMessage)
	if quote.Data.Symbol != "AAPL" || *quote.Data.Last != "338.6" || quote.Data.Mark != nil || quote.Source.ConnectionAccountID != "acc-1" || string(quote.Raw()) == "" {
		t.Fatalf("unexpected quote %+v", quote)
	}
}

func TestAStreamReconnectsWithANewSessionAndSubscribesAgain(t *testing.T) {
	ops := make(chan map[string]any, 16)
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		if n == 1 {
			go readOps(ctx, conn, ops)
			<-ops
			conn.Close(websocket.StatusGoingAway, "restart")
			return
		}
		readOps(ctx, conn, ops)
	})
	sessions := &fakeSessions{url: wsURL(g)}
	stream := NewStream(sessions, MarketStream, append(newQuiet(), noJitter, WithStreamSubscription(QuoteSubscription("AAPL")))...)
	hellos := 0
	seen, err := collect(t, stream, func(m StreamMessage) bool {
		if m.StreamType() == "hello" {
			hellos++
		}
		return m.StreamType() == "subscribed" && hellos == 2
	})
	if err != nil {
		t.Fatal(err)
	}
	var reconnecting *ReconnectingMessage
	for _, m := range seen {
		if r, ok := m.(*ReconnectingMessage); ok {
			reconnecting = r
		}
	}
	if sessions.opens.Load() != 2 || g.header(2).Get("Authorization") != "Bearer ticket-2" || reconnecting == nil || reconnecting.Attempt != 1 || reconnecting.Wait != time.Second {
		t.Fatalf("want a second session and ticket after a 1 second wait: opens %d, %+v", sessions.opens.Load(), reconnecting)
	}
}

func TestAStreamPingsAndReconnectsAfterSilence(t *testing.T) {
	pinged, drained := make(chan struct{}, 4), make(chan struct{})
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		if n == 1 { // reads the pings and never answers
			// The stream drops the socket without waiting for the server: what it sent is read only when this returns.
			defer close(drained)
			for {
				if _, _, err := conn.Read(ctx); err != nil {
					return
				}
				select {
				case pinged <- struct{}{}:
				default:
				}
			}
		}
		<-ctx.Done()
	})
	// One ping, and one silence check that waits for the first hello (a timer that ends before the socket is read would close it unheard).
	helloSeen := make(chan struct{})
	clock := &instantClock{from: time.Now(), step: 7 * time.Second, limits: map[time.Duration]int{9 * time.Second: 1, 40 * time.Second: 1}, gates: map[time.Duration]chan struct{}{40 * time.Second: helloSeen}}
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, noJitter, WithStreamClock(clock), WithStreamTimings(9*time.Second, 40*time.Second, time.Minute))
	hellos := 0
	_, err := collect(t, stream, func(m StreamMessage) bool {
		if m.StreamType() == "hello" {
			hellos++
			if hellos == 1 {
				close(helloSeen)
			}
		}
		return hellos == 2
	})
	<-drained
	if err != nil || len(pinged) == 0 {
		t.Fatalf("want a ping and a reconnect after the silence: %v, %d pings", err, len(pinged))
	}
}

func TestAStreamRenewsTheSessionWithTheNewTicketBeforeItEnds(t *testing.T) {
	ops := make(chan map[string]any, 16)
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, 30*time.Minute)
		readOps(ctx, conn, ops)
	})
	sessions := &fakeSessions{url: wsURL(g)}
	stream := NewStream(sessions, TradingStream, quiet(&instantClock{from: time.Now(), renewals: 1})...)
	_, err := collect(t, stream, isType("reauthorized"))
	if err != nil {
		t.Fatal(err)
	}
	var reauthorize map[string]any
	for reauthorize == nil { // the gateway records an op after it answered it
		if op := <-ops; op["op"] == "reauthorize" {
			reauthorize = op
		}
	}
	if reauthorize["ticket"] != "ticket-2" || sessions.opens.Load() != 2 || g.conns.Load() != 1 {
		t.Fatalf("want a reauthorize with the second ticket on the same socket: %v, %d sessions, %d sockets", reauthorize, sessions.opens.Load(), g.conns.Load())
	}
}

func TestEachCloseCodeEndsOrContinuesTheStreamAsDocumented(t *testing.T) {
	cases := []struct {
		code      websocket.StatusCode
		options   []StreamOption
		want      error
		reconnect bool
	}{
		{4400, nil, ErrStreamProtocol, false},
		{4403, nil, ErrStreamAccessRemoved, false},
		{4410, nil, ErrStreamIdle, false},
		{4409, nil, ErrStreamReplaced, false},
		{4409, []StreamOption{StreamReconnectWhenReplaced()}, nil, true},
		{1001, nil, nil, true},
		{4429, nil, nil, true},
	}
	for _, c := range cases {
		g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
			hello(ctx, conn, time.Hour)
			if n == 1 {
				conn.Close(c.code, "scripted")
				return
			}
			<-ctx.Done()
		})
		options := append(append([]StreamOption{noJitter}, newQuiet()...), c.options...)
		stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, options...)
		hellos := 0
		_, err := collect(t, stream, func(m StreamMessage) bool {
			if m.StreamType() == "hello" {
				hellos++
			}
			return hellos == 2
		})
		if c.reconnect && (err != nil || hellos != 2) {
			t.Errorf("%d: want a reconnect, got %v after %d hellos", c.code, err, hellos)
		}
		if !c.reconnect && (!errors.Is(err, c.want) || g.conns.Load() != 1) {
			t.Errorf("%d: want %v without a reconnect, got %v after %d connections", c.code, c.want, err, g.conns.Load())
		}
	}
}

func TestAGoodbyeWithAReconnectDelayIsWaitedForWithJitter(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		if n == 1 {
			send(ctx, conn, map[string]any{"type": "goodbye", "reason": "going_away", "reconnect_after_ms": 4000, "ts": "2026-12-19T15:00:00Z"})
			conn.Close(websocket.StatusGoingAway, "restart")
			return
		}
		<-ctx.Done()
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, append(newQuiet(), WithStreamJitter(func() float64 { return 0.5 }))...)
	seen, err := collect(t, stream, func(m StreamMessage) bool { return m.StreamType() == "hello" && g.conns.Load() == 2 })
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range seen {
		if r, ok := m.(*ReconnectingMessage); ok && r.Wait != 4*time.Second+3*time.Second {
			t.Fatalf("want 4 s plus half of 1.5 times 4 s, got %v", r.Wait)
		}
	}
}

func TestTheWaitBeforeAReconnectEndsWhenTheStreamIsClosed(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		send(ctx, conn, map[string]any{"type": "goodbye", "reason": "going_away", "reconnect_after_ms": 600000, "ts": "2026-12-19T15:00:00Z"})
		conn.Close(websocket.StatusGoingAway, "restart")
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream)
	finished := make(chan error, 1)
	go func() {
		var last error
		for message, err := range stream.Messages(context.Background()) {
			last = err
			if message != nil && message.StreamType() == "reconnecting" {
				stream.Close()
				stream.Close()
			}
		}
		finished <- last
	}()
	// A Close that does not interrupt the wait for the reconnect hangs here, and the test binary's own timeout reports it.
	if err := <-finished; err != nil {
		t.Fatalf("a closed stream ends without an error, got %v", err)
	}
}

func TestAnUnknownMessageTypeAndGarbageAreDeliveredAsUnknownAndTheStreamGoesOn(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		send(ctx, conn, map[string]any{"type": "from.the.future", "ts": "2026-12-19T15:00:00Z", "x": 1})
		_ = conn.Write(ctx, websocket.MessageText, []byte("not json"))
		send(ctx, conn, map[string]any{"type": "account.status", "ts": "2026-12-19T15:00:00Z", "connection_account_id": "acc-1", "mode": "live", "broker_slug": "tradovate", "platform_broker_slug": "tradovate", "channel": "orders", "state": "some_new_state"})
		// Read (and so answer the close frame of) the client: a gateway that never reads makes the client's close wait its 5 s handshake timeout.
		_ = conn.CloseRead(ctx)
		<-ctx.Done()
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, TradingStream)
	seen, err := collect(t, stream, isType("account.status"))
	if err != nil {
		t.Fatal(err)
	}
	future, garbage := seen[1].(*UnknownMessage), seen[2].(*UnknownMessage)
	status := seen[3].(*AccountStatusMessage)
	if future.StreamType() != "from.the.future" || !strings.Contains(string(future.Raw()), `"x":1`) || garbage.StreamType() != "undecodable" || status.State != "some_new_state" || status.ConnectionAccountID != "acc-1" || status.Channel != StreamChannelOrders {
		t.Fatalf("unexpected messages %+v %+v %+v", future, garbage, status)
	}
}

func TestASlowConsumerLosesOldQuotesAndNeverAnOrderOrASnapshot(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		for i := range 50 {
			send(ctx, conn, map[string]any{"type": "quote", "ts": "2026-12-19T15:00:00Z", "subscriptions": []string{}, "source": map[string]any{"source": "massive"}, "data": map[string]any{"symbol": "AAPL", "last": string(rune('0' + i%10))}})
		}
		send(ctx, conn, map[string]any{"type": "snapshot", "ts": "2026-12-19T15:00:00Z", "subscription_id": "sub_1", "connection_account_id": "acc-1", "mode": "paper", "broker_slug": "alpaca", "platform_broker_slug": "alpaca", "stream": "positions", "seq": 1, "as_of": "2026-12-19T15:00:00Z", "reason": "subscribe", "part": 1, "parts": 1, "data": []any{map[string]any{"symbol": "AAPL", "asset_class": "us_equity", "side": "long", "quantity": "10", "average_entry_price": "150", "unrealized_pl": "5", "market_value": "1505"}}})
		<-ctx.Done()
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, TradingStream, WithStreamQueueSize(4))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var snapshot *SnapshotMessage
	quotes := 0
	first := true
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if first { // hold the consumer until the snapshot, the last frame, is in the queue: the 50 quotes before it have been through it
			first = false
			for !stream.queued(func(m StreamMessage) bool { _, ok := m.(*SnapshotMessage); return ok }) && ctx.Err() == nil {
				runtime.Gosched()
			}
		}
		switch m := message.(type) {
		case *QuoteMessage:
			quotes++
		case *SnapshotMessage:
			snapshot = m
		}
		if snapshot != nil {
			break
		}
	}
	if snapshot == nil || len(snapshot.Positions) != 1 || snapshot.Positions[0].Quantity != "10" || snapshot.Reason != SnapshotSubscribe || quotes >= 50 {
		t.Fatalf("want the snapshot and fewer quotes than were sent: %d quotes, %+v", quotes, snapshot)
	}
}

func TestAHandshakeRefusalWithRetryAfterIsWaitedForAndNeverNamesTheTicket(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		<-ctx.Done()
	})
	g.refuse = func(n int, w http.ResponseWriter) bool {
		if n == 1 {
			w.Header().Set("Retry-After", "7")
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return true
		}
		return false
	}
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, append(newQuiet(), noJitter)...)
	seen, err := collect(t, stream, isType("hello"))
	if err != nil {
		t.Fatal(err)
	}
	reconnecting := seen[0].(*ReconnectingMessage)
	if reconnecting.Wait != 7*time.Second || strings.Contains(reconnecting.Err.Error(), "ticket") {
		t.Fatalf("want a 7 second wait and an error without the ticket, got %v %v", reconnecting.Wait, reconnecting.Err)
	}
}

func TestAHostileRetryAfterIsCappedAtAnHourSoItCannotStallTheStream(t *testing.T) {
	for name, header := range map[string]string{"seconds": "315360000", "a date": "Fri, 31 Dec 9999 23:59:59 GMT"} {
		g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
			hello(ctx, conn, time.Hour)
			<-ctx.Done()
		})
		g.refuse = func(n int, w http.ResponseWriter) bool {
			if n == 1 {
				w.Header().Set("Retry-After", header)
				http.Error(w, "starting", http.StatusServiceUnavailable)
				return true
			}
			return false
		}
		stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, append(newQuiet(), noJitter)...)
		seen, err := collect(t, stream, func(m StreamMessage) bool { _, ok := m.(*ReconnectingMessage); return ok })
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if wait := seen[0].(*ReconnectingMessage).Wait; wait != time.Hour {
			t.Errorf("%s: waited %v, want an hour", name, wait)
		}
	}

	// The same for a refusal of the session call.
	sessions := &fakeSessions{err: &Error{kind: ErrRateLimit, StatusCode: 429, RetryAfter: 315360000 * time.Second}}
	stream := NewStream(sessions, MarketStream, append(newQuiet(), noJitter)...)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if reconnecting, ok := message.(*ReconnectingMessage); ok {
			if reconnecting.Wait != time.Hour {
				t.Errorf("session call: waited %v, want an hour", reconnecting.Wait)
			}
			break
		}
	}
}

func TestAnErrorOfTheSessionCallThatARetryCannotFixEndsTheStream(t *testing.T) {
	stream := NewStream(&fakeSessions{err: &Error{kind: ErrPermission, StatusCode: 403}}, MarketStream)
	_, err := collect(t, stream, func(StreamMessage) bool { return false })
	if !errors.Is(err, ErrPermission) {
		t.Fatalf("want a permission error, got %v", err)
	}
}

func TestAStreamIsReadOnceAndSubscribeSendsOnALiveConnection(t *testing.T) {
	ops := make(chan map[string]any, 16)
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		readOps(ctx, conn, ops)
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if message.StreamType() == "hello" {
			stream.Subscribe(StreamSubscription{Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"MSFT"}, MinInterval: 250 * time.Millisecond})
		}
		if message.StreamType() == "subscribed" {
			break
		}
	}
	command := <-ops
	if command["op"] != "subscribe" || command["min_interval_ms"] != float64(250) {
		t.Fatalf("unexpected command %v", command)
	}
	for _, err := range stream.Messages(ctx) {
		if !errors.Is(err, ErrStreamStarted) {
			t.Fatalf("want ErrStreamStarted, got %v", err)
		}
	}
}

func TestTheStateOfTheStreamIsDeliveredAndEndsWithEnded(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		if n == 1 {
			conn.Close(4509, "slow")
			return
		}
		conn.Close(4403, "gone")
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, append(newQuiet(), noJitter)...)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var states []string
	var reconnecting *ReconnectingMessage
	var ended *EndedMessage
	var last error
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			last = err
			continue
		}
		switch m := message.(type) {
		case *ConnectingMessage:
			states = append(states, "connecting")
		case *ConnectedMessage:
			states = append(states, "connected:"+strconv.FormatBool(m.Reconnected))
		case *ReconnectingMessage:
			states, reconnecting = append(states, "reconnecting"), m
		case *EndedMessage:
			states, ended = append(states, "ended"), m
		}
	}
	if got := strings.Join(states, ","); got != "connecting,connected:false,reconnecting,connecting,connected:true,ended" {
		t.Fatalf("unexpected states %s", got)
	}
	if reconnecting.Reason != StreamReasonSlowConsumer || reconnecting.Code != 4509 || reconnecting.Attempt != 1 {
		t.Fatalf("unexpected reconnecting %+v", reconnecting)
	}
	var endError *StreamEndError
	if !errors.As(reconnecting.Err, &endError) || endError.Code != 4509 || strings.Contains(reconnecting.Err.Error(), "StatusCode") || strings.Contains(reconnecting.Err.Error(), "received close frame") {
		t.Fatalf("the reason is not typed: %v", reconnecting.Err)
	}
	if ended.Reason != StreamReasonAccessRemoved || !errors.Is(ended.Err, ErrStreamAccessRemoved) || !errors.Is(last, ErrStreamAccessRemoved) {
		t.Fatalf("unexpected end %+v %v", ended, last)
	}
}

func TestCloseEndsWithAnEndedMessageWithoutAnError(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		<-ctx.Done()
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var ended *EndedMessage
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if message.StreamType() == "connected" {
			stream.Close()
		}
		if m, ok := message.(*EndedMessage); ok {
			ended = m
		}
	}
	if ended == nil || ended.Reason != StreamReasonClosed || ended.Err != nil {
		t.Fatalf("unexpected end %+v", ended)
	}
}

func TestUnsubscribeTellsTheGatewayAndIsNotRepeatedAfterAReconnect(t *testing.T) {
	ops := make(chan map[string]any, 32)
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		go func() {
			for {
				_, data, err := conn.Read(ctx)
				if err != nil {
					return
				}
				var command map[string]any
				_ = json.Unmarshal(data, &command)
				ops <- command
				if command["op"] == "subscribe" {
					send(ctx, conn, map[string]any{"type": "subscribed", "id": command["id"], "subscription_id": "sub_" + command["id"].(string)})
				}
				if command["op"] == "unsubscribe" {
					send(ctx, conn, map[string]any{"type": "unsubscribed", "id": command["id"], "subscription_id": command["subscription_id"]})
					if n == 1 {
						conn.Close(4503, "restart")
					}
				}
			}
		}()
		<-ctx.Done()
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, append(newQuiet(), noJitter,
		WithStreamSubscription(StreamSubscription{ID: "mine", Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"AAPL"}}))...)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	other := ""
	reconnected, resubscribed := false, false
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		switch m := message.(type) {
		case *SubscribedMessage:
			if m.ID == "mine" && other == "" {
				other = stream.Subscribe(StreamSubscription{Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"MSFT"}})
			} else if m.ID == other && !reconnected {
				if !stream.Unsubscribe("mine") || stream.Unsubscribe("mine") || stream.Unsubscribe("nope") {
					t.Fatal("Unsubscribe must answer true once, then false")
				}
			} else if m.ID == other {
				resubscribed = true // the gateway has the other subscription again, and "mine" would have been sent before it
			}
		case *ConnectedMessage:
			reconnected = reconnected || m.Reconnected
		}
		if resubscribed {
			break
		}
	}
	// The gateway records a command before it answers it, so everything it was sent is here.
	var seen []string
loop:
	for {
		select {
		case command := <-ops:
			seen = append(seen, fmt.Sprint(command["op"], ":", command["id"]))
		default:
			break loop
		}
	}
	got := strings.Join(seen, " ")
	if !strings.Contains(got, "unsubscribe:umine") || !strings.Contains(got, "subscribe:mine") {
		t.Fatalf("unexpected commands %s", got)
	}
	afterReconnect := got[strings.Index(got, "unsubscribe:umine")+len("unsubscribe:umine"):]
	if strings.Contains(afterReconnect, "subscribe:mine") {
		t.Fatalf("a withdrawn subscription was sent again: %s", got)
	}
}

func TestTheGatewayOptionReplacesTheHostAndKeepsThePath(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		<-ctx.Done()
	})
	sessions := &fakeSessions{url: "wss://unreachable.invalid:1"}
	stream := NewStream(sessions, MarketStream, WithStreamGatewayURL(wsURL(g)))
	if _, err := collect(t, stream, isType("hello")); err != nil {
		t.Fatalf("the stream did not reach the configured gateway: %v", err)
	}
	t.Setenv("TRADERSPOST_GATEWAY_URL", wsURL(g))
	var dialed string
	ignoring := NewStream(sessions, TradingStream, WithStreamDialer(func(_ context.Context, url string, _ *websocket.DialOptions) (StreamConn, *http.Response, error) {
		dialed = url
		return nil, nil, errors.New("stopped before the network")
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for message := range ignoring.Messages(ctx) {
		if _, again := message.(*ReconnectingMessage); again {
			break
		}
	}
	if dialed != "wss://unreachable.invalid:1" {
		t.Fatalf("the gateway of the environment must be ignored, the stream dialed %q", dialed)
	}
	if _, err := collect(t, NewStream(sessions, MarketStream, WithStreamGatewayURL("wss://relay.internal/path?with=query")), isType("hello")); !errors.Is(err, ErrStreamGatewayURL) {
		t.Fatalf("want ErrStreamGatewayURL, got %v", err)
	}
}

func TestAGatewayWithAPathIsAPrefixOfTheStreamPath(t *testing.T) {
	for gateway, want := range map[string]string{
		"https://proxy.example/tp":    "https://proxy.example/tp/stream/market",
		"https://proxy.example/tp/":   "https://proxy.example/tp/stream/market",
		"https://proxy.example/a/b//": "https://proxy.example/a/b/stream/market",
		"https://proxy.example/":      "https://proxy.example/stream/market",
		"https://proxy.example":       "https://proxy.example/stream/market",
	} {
		var dialed string
		stream := NewStream(&fakeSessions{url: "wss://unreachable.invalid:1/stream/market"}, MarketStream, WithStreamGatewayURL(gateway),
			WithStreamDialer(func(_ context.Context, url string, _ *websocket.DialOptions) (StreamConn, *http.Response, error) {
				dialed = url
				return nil, nil, errors.New("stopped before the network")
			}))
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		for message := range stream.Messages(ctx) {
			if _, again := message.(*ReconnectingMessage); again {
				break
			}
		}
		cancel()
		if dialed != want {
			t.Errorf("gateway %q: dialed %q, want %q", gateway, dialed, want)
		}
	}
}

// sharedFrame is one frame of the real gateway (`testdata/real_frames.json`, the same file in every SDK, from `contract/real-frames.json`)
// with the facts every SDK asserts about it.
type sharedFrame struct {
	Name     string         `json:"name"`
	Endpoint string         `json:"endpoint"`
	Frame    map[string]any `json:"frame"`
	Expect   map[string]any `json:"expect"`
}

// realFrames are the frames of a real paper account on the trading and market endpoints (ids replaced): the gateway of these tests
// replays them, so the decoder is checked against what the gateway sends and not against what the SDK expects.
func realFrames(t *testing.T) []sharedFrame {
	t.Helper()
	raw, err := os.ReadFile("testdata/real_frames.json")
	if err != nil {
		t.Fatal(err)
	}
	var document struct {
		Frames []sharedFrame `json:"frames"`
	}
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	return document.Frames
}

// factsOf is what a decoded message says, in the words of the shared expectations (the wire's names, the same list in every SDK).
func factsOf(t *testing.T, message StreamMessage) map[string]any {
	t.Helper()
	text := func(s *string) any {
		if s == nil {
			return nil
		}
		return *s
	}
	switch m := message.(type) {
	case *HelloMessage:
		return map[string]any{"type": "hello", "heartbeat_interval_ms": float64(m.HeartbeatIntervalMs), "accounts": float64(len(m.Accounts))}
	case *SubscribedMessage:
		return map[string]any{"type": "subscribed", "subscription_id": m.SubscriptionID}
	case *SnapshotMessage:
		facts := map[string]any{"type": "snapshot", "stream": string(m.Stream), "seq": float64(m.Seq), "reason": string(m.Reason), "part": float64(m.Part), "parts": float64(m.Parts)}
		if m.Stream == StreamChannelOrders {
			facts["items"], facts["symbol"] = float64(len(m.Orders)), m.Orders[0].Symbol
		} else {
			facts["items"], facts["symbol"] = float64(len(m.Positions)), m.Positions[0].Symbol
		}
		return facts
	case *OrderMessage:
		var fill any
		if m.Fill != nil {
			fill = m.Fill.Price
		}
		return map[string]any{
			"type": "order", "event": string(m.Event), "seq": float64(m.Seq), "id": *m.Data.Id, "status": string(m.Data.Status), "symbol": m.Data.Symbol,
			"quantity": m.Data.Quantity, "filled_quantity": m.Data.FilledQuantity, "fill_price": fill,
		}
	case *PositionMessage:
		return map[string]any{
			"type": "position", "seq": float64(m.Seq), "symbol": m.Data.Symbol, "side": string(m.Data.Side), "closed": m.Data.Closed,
			"quantity": m.Data.Quantity, "average_entry_price": text(m.Data.AverageEntryPrice),
		}
	case *QuoteMessage:
		return map[string]any{"type": "quote", "symbol": m.Data.Symbol, "bid": text(m.Data.Bid), "ask": text(m.Data.Ask), "broker_slug": m.Source.BrokerSlug}
	case *AccountStatusMessage:
		return map[string]any{"type": "account.status", "state": string(m.State), "channel": string(m.Channel)}
	case *ErrorMessage:
		return map[string]any{"type": "error", "code": m.Code, "message": m.Message}
	}
	t.Fatalf("a real %s frame decoded to %T", message.StreamType(), message)
	return nil
}

func TestRealFramesDecodeThroughTheDecoder(t *testing.T) {
	for _, entry := range realFrames(t) {
		encoded, _ := json.Marshal(entry.Frame)
		message := decodeStreamMessage(encoded)
		facts := factsOf(t, message)
		if !reflect.DeepEqual(facts, entry.Expect) {
			t.Fatalf("%s: read as %v, want %v", entry.Name, facts, entry.Expect)
		}
		// What the facts leave out: the envelope and the typed values of the account the frame is of.
		switch m := message.(type) {
		case *OrderMessage:
			if m.ConnectionAccountID == "" || m.Mode != TradingModePaper || m.BrokerSlug != "alpaca" || len(m.Subscriptions) != 1 || m.Ts.IsZero() || m.Stream != StreamChannelOrders {
				t.Fatalf("%s lost the account or the envelope: %+v", entry.Name, m)
			}
		case *PositionMessage:
			if m.ConnectionAccountID == "" || m.Stream != StreamChannelPositions || m.Ts.IsZero() {
				t.Fatalf("%s lost the account or the envelope: %+v", entry.Name, m)
			}
		case *SnapshotMessage:
			if m.ConnectionAccountID == "" || m.AsOf.IsZero() {
				t.Fatalf("%s lost its envelope: %+v", entry.Name, m)
			}
		}
	}
}

// replayRealFrames has the gateway of a test send the frames of one endpoint after its own hello and returns what a Stream of that
// endpoint delivers of them, until it has delivered as many as there are or the last one.
func replayRealFrames(t *testing.T, endpoint StreamEndpoint, frames []sharedFrame, want func(StreamMessage) bool) []StreamMessage {
	t.Helper()
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		for _, entry := range frames {
			send(ctx, conn, entry.Frame)
		}
		<-ctx.Done()
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, endpoint)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var seen []StreamMessage
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			t.Fatalf("after %d of %d frames: %v", len(seen), len(frames), err)
		}
		if message.Raw() == nil {
			continue // what the client says of itself (connecting, connected), not what the gateway sent
		}
		if unknown, ok := message.(*UnknownMessage); ok {
			t.Fatalf("a real frame reached the stream as unknown: %s", unknown.Raw())
		}
		seen = append(seen, message)
		if want(message) {
			break
		}
	}
	return seen[1:] // the gateway of the test says hello first, as the real one does
}

func framesOf(t *testing.T, endpoint string) []sharedFrame {
	t.Helper()
	var of []sharedFrame
	for _, entry := range realFrames(t) {
		if entry.Endpoint == endpoint {
			of = append(of, entry)
		}
	}
	return of
}

func TestRealTradingFramesReachAStreamInOrder(t *testing.T) {
	frames := framesOf(t, "trading")
	count := 0
	seen := replayRealFrames(t, TradingStream, frames, func(StreamMessage) bool { count++; return count == len(frames)+1 })
	for i, entry := range frames {
		if facts := factsOf(t, seen[i]); !reflect.DeepEqual(facts, entry.Expect) {
			t.Fatalf("message %d (%s): read as %v, want %v", i, entry.Name, facts, entry.Expect)
		}
	}
}

// A quote that is not read before the next one of its symbol is replaced by it (a slow consumer sees the latest): the market frames
// come out in order, but a quote may be missing.
func TestRealMarketFramesReachAStream(t *testing.T) {
	frames := framesOf(t, "market")
	last := frames[len(frames)-1]
	seen := replayRealFrames(t, MarketStream, frames, func(message StreamMessage) bool {
		return message.StreamType() == "quote" && reflect.DeepEqual(factsOf(t, message), last.Expect)
	})
	next := 0
	for _, message := range seen {
		facts := factsOf(t, message)
		for next < len(frames) && !reflect.DeepEqual(facts, frames[next].Expect) {
			next++
		}
		if next == len(frames) {
			t.Fatalf("a market message was not one of the real frames, in order: %v", facts)
		}
		next++
	}
}

// queued is whether a message that matches waits in the queue of the stream (tests only).
func (s *Stream) queued(match func(StreamMessage) bool) bool {
	s.mu.Lock()
	queue := s.queue
	s.mu.Unlock()
	if queue == nil {
		return false
	}
	queue.mu.Lock()
	defer queue.mu.Unlock()
	for _, item := range queue.items {
		if match(item) {
			return true
		}
	}
	return false
}

// marketOnly is a session of a token whose only account is TradersPost Paper: the account lists with `quotes` only, and there is a
// ticket for the market endpoint alone.
type marketOnly struct{ url string }

func (m marketOnly) Open(context.Context, *CreateStreamingSessionInput, ...CallOption) (*StreamingSession, error) {
	return &StreamingSession{
		Subprotocol: "traderspost.v1",
		Endpoints:   StreamingEndpoints{Market: &StreamingEndpoint{Url: m.url, Ticket: "ticket-m"}},
		Accounts: []StreamingAccount{{ConnectionAccountId: "ca_paper", Mode: TradingModePaper, BrokerSlug: "traderspost", PlatformBrokerSlug: "traderspost", Name: "Paper",
			Channels: []StreamChannel{StreamChannelQuotes}}},
	}, nil
}

func marketOnlyGateway(t *testing.T, ops chan map[string]any, subscribed chan map[string]any, quote map[string]any) *gateway {
	return newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		send(ctx, conn, map[string]any{"type": "hello", "ts": "2026-12-20T12:00:00Z", "session_id": "ses_1", "expires_at": time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano), "heartbeat_interval_ms": 25000,
			"accounts": []any{map[string]any{"connection_account_id": "ca_paper", "mode": "paper", "broker_slug": "traderspost", "platform_broker_slug": "traderspost", "channels": []string{"quotes"}}},
			"sources":  []any{map[string]any{"source": "massive", "channels": []string{"quotes"}}}})
		go readOps(ctx, conn, ops)
		subscribed <- <-ops
		send(ctx, conn, quote)
		<-ctx.Done()
	})
}

func TestAMarketOnlySessionWithAPaperAccountDeliversQuotesTaggedWithItsId(t *testing.T) {
	ops := make(chan map[string]any, 16)
	subscribed := make(chan map[string]any, 1)
	g := marketOnlyGateway(t, ops, subscribed, map[string]any{"type": "quote", "ts": "2026-12-20T12:00:00Z", "subscriptions": []string{"sub_1"},
		"source": map[string]any{"connection_account_id": "ca_paper", "mode": "paper", "broker_slug": "traderspost", "platform_broker_slug": "traderspost"},
		"data":   map[string]any{"symbol": "AAPL", "asset_class": "us_equity", "bid": "338.50", "ask": "338.75", "last": "338.6", "mark": nil, "quoted_at": "2026-12-20T12:00:00Z", "status": "realtime", "source": "massive"}})
	stream := NewStream(marketOnly{url: wsURL(g)}, MarketStream, append(newQuiet(), WithStreamSubscription(QuoteSubscription("AAPL")))...)
	seen, err := collect(t, stream, isType("quote"))
	if err != nil {
		t.Fatal(err)
	}
	hello := seen[0].(*HelloMessage)
	if len(hello.Accounts) != 1 || hello.Accounts[0].ConnectionAccountID != "ca_paper" || !reflect.DeepEqual(hello.Accounts[0].Channels, []StreamChannel{StreamChannelQuotes}) || hello.Accounts[0].Mode != TradingModePaper {
		t.Fatalf("a Paper account with only quotes must parse, got %+v", hello.Accounts)
	}
	quote := seen[len(seen)-1].(*QuoteMessage)
	if quote.Source.ConnectionAccountID != "ca_paper" || quote.Source.Source != "" || quote.Data.Symbol != "AAPL" {
		t.Fatalf("the quote must be tagged with the Paper account's id, got %+v", quote)
	}
	if g.header(1).Get("Authorization") != "Bearer ticket-m" {
		t.Fatalf("unexpected handshake headers %v", g.header(1))
	}
	command := <-subscribed
	if command["op"] != "subscribe" || command["accounts"] != nil || command["sources"] != nil {
		t.Fatalf("a subscription with no accounts means every account, got %v", command)
	}
}

func TestAMarketOnlySessionDeliversQuotesFromASourceSubscription(t *testing.T) {
	ops := make(chan map[string]any, 16)
	subscribed := make(chan map[string]any, 1)
	g := marketOnlyGateway(t, ops, subscribed, map[string]any{"type": "quote", "ts": "2026-12-20T12:00:00Z", "subscriptions": []string{"sub_1"}, "source": map[string]any{"source": "massive"},
		"data": map[string]any{"symbol": "AAPL", "asset_class": "us_equity", "bid": "338.50", "ask": "338.75", "last": "338.6", "mark": nil, "quoted_at": "2026-12-20T12:00:00Z", "status": "realtime", "source": "massive"}})
	subscription := QuoteSubscription("AAPL")
	subscription.Sources = []string{"massive"}
	stream := NewStream(marketOnly{url: wsURL(g)}, MarketStream, append(newQuiet(), WithStreamSubscription(subscription))...)
	seen, err := collect(t, stream, isType("quote"))
	if err != nil {
		t.Fatal(err)
	}
	hello := seen[0].(*HelloMessage)
	if len(hello.Sources) != 1 || hello.Sources[0].Source != "massive" || hello.Sources[0].Channels[0] != StreamChannelQuotes {
		t.Fatalf("unexpected hello %+v", hello)
	}
	quote := seen[len(seen)-1].(*QuoteMessage)
	if quote.Source.Source != "massive" || quote.Source.ConnectionAccountID != "" {
		t.Fatalf("unexpected quote %+v", quote)
	}
	command := <-subscribed
	if command["op"] != "subscribe" || !reflect.DeepEqual(command["sources"], []any{"massive"}) {
		t.Fatalf("the subscription must name the source, got %v", command)
	}
}

func TestATradingStreamOfAMarketOnlySessionEndsWithAClearErrorAndNeverConnects(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) { <-ctx.Done() })
	stream := NewStream(marketOnly{url: wsURL(g)}, TradingStream, append(newQuiet(), WithStreamSubscription(TradingSubscription()))...)
	seen, err := collect(t, stream, func(StreamMessage) bool { return false })
	if !errors.Is(err, ErrStreamEndpointUnavailable) {
		t.Fatalf("want ErrStreamEndpointUnavailable, got %v", err)
	}
	if !strings.Contains(err.Error(), "none of its accounts carries orders and positions") || strings.Contains(err.Error(), "Paper account cannot") {
		t.Fatalf("the error should say why: %v", err)
	}
	if len(seen) != 0 {
		t.Fatalf("no message may arrive before the error, got %v", seen)
	}
	if g.conns.Load() != 0 {
		t.Fatalf("the stream must not dial without a ticket, got %d connections", g.conns.Load())
	}
}

func TestAFrameIsReadTheSameWhereverItsTypeIsAndWhateverItsTypeIs(t *testing.T) {
	cases := []struct {
		name, frame, kind string
	}{
		{"type first", `{"type":"pong","ts":"2026-01-01T00:00:00Z","id":"p1"}`, "pong"},
		{"type later", `{"ts":"2026-01-01T00:00:00Z","id":"p1","type":"pong"}`, "pong"},
		{"type with spaces", `{ "type" : "pong", "ts":"2026-01-01T00:00:00Z" }`, "pong"},
		{"a type of a later version", `{"type":"from.the.future","x":1}`, "from.the.future"},
		{"a type first that does not parse as its message", `{"type":"pong","ts":"not a time"}`, "pong"},
		{"truncated", `{"type":"pong","ts":`, "undecodable"},
		{"not an object", `[1]`, "undecodable"},
		{"an escaped type", `{"type":"pong"}`, "pong"},
		{"a snapshot without data", `{"type":"snapshot","stream":"orders","seq":1}`, "snapshot"},
	}
	for _, c := range cases {
		message := decodeStreamMessage([]byte(c.frame))
		if got := message.StreamType(); got != c.kind {
			t.Errorf("%s: type %q, want %q", c.name, got, c.kind)
		}
		if string(message.Raw()) != c.frame && message.Raw() != nil {
			t.Errorf("%s: raw %q is not the frame", c.name, message.Raw())
		}
	}
	if _, ok := decodeStreamMessage([]byte(`{"type":"pong","ts":"not a time"}`)).(*UnknownMessage); !ok {
		t.Error("a frame that is not its message is an UnknownMessage")
	}
	if _, ok := decodeStreamMessage([]byte(`{"ts":"2026-01-01T00:00:00Z","type":"pong"}`)).(*PongMessage); !ok {
		t.Error("a type that is not first is still read as its message")
	}
}

func TestASubscriptionIDThatIsUsedAgainCanBeUnsubscribedAgain(t *testing.T) {
	ops := make(chan map[string]any, 32)
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		answered := 0
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var command map[string]any
			_ = json.Unmarshal(data, &command)
			ops <- command
			if command["op"] == "subscribe" {
				answered++
				send(ctx, conn, map[string]any{"type": "subscribed", "id": command["id"], "subscription_id": "sub_" + strconv.Itoa(answered)})
			}
		}
	})
	subscription := StreamSubscription{ID: "mine", Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"AAPL"}}
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, append(newQuiet(), WithStreamSubscription(subscription))...)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var unsubscribed []string
	next := func() {
		for {
			select {
			case command := <-ops:
				if command["op"] == "unsubscribe" {
					unsubscribed = append(unsubscribed, command["subscription_id"].(string))
					return
				}
			case <-ctx.Done():
				t.Errorf("no second unsubscribe, only %v", unsubscribed)
				return
			}
		}
	}
	answers := 0
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := message.(*SubscribedMessage); !ok {
			continue
		}
		answers++
		stream.Unsubscribe("mine")
		next()
		if answers == 2 {
			break
		}
		stream.Subscribe(subscription)
	}
	if strings.Join(unsubscribed, " ") != "sub_1 sub_2" {
		t.Fatalf("want both unsubscribed, got %v", unsubscribed)
	}
}

func TestAStreamReconnectsWhenTheSessionAnswerIsCutOff(t *testing.T) {
	for _, status := range []int{201, 429, 503} {
		client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){cutOffAnswer(status)})
		var reconnecting *ReconnectingMessage
		for message, err := range NewStream(client.Streaming, TradingStream).Messages(context.Background()) {
			if err != nil {
				t.Errorf("%d: the stream ended: %v", status, err)
				break
			}
			if m, ok := message.(*ReconnectingMessage); ok {
				reconnecting = m
				break
			}
		}
		if reconnecting == nil || !errors.Is(reconnecting.Err, ErrConnection) {
			t.Errorf("%d: want a reconnect, got %+v", status, reconnecting)
		}
	}
}

func TestTheHandshakeOfAStreamFollowsNoRedirect(t *testing.T) {
	followed := false
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		followed = true
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(elsewhere.Close)
	gateway := httptest.NewServer(http.RedirectHandler(elsewhere.URL, http.StatusTemporaryRedirect))
	t.Cleanup(gateway.Close)
	session := `{"subprotocol":"traderspost.v1","endpoints":{"trading":{"url":"` + gateway.URL + `/stream/trading","ticket":"t","expires_at":"2030-01-01T00:00:00Z"}},"accounts":[],"limits":{},"sources":[]}`

	for name, options := range map[string][]StreamOption{
		"the default client":     nil,
		"a client of the caller": {WithStreamHTTPClient(&http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return nil }})},
	} {
		followed = false
		client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(201, session)})
		for message, err := range NewStream(client.Streaming, TradingStream, options...).Messages(context.Background()) {
			if _, ok := message.(*ReconnectingMessage); ok || err != nil {
				break
			}
		}
		if followed {
			t.Errorf("%s: the handshake followed the redirect with its ticket", name)
		}
	}
}

// cutGateway speaks the WebSocket protocol by hand, so that it can drop the connection in the middle of a message: the first connection
// sends hello, then `tail` (bytes of an unfinished message) and ends, and later connections stay up after their hello.
func cutGateway(t *testing.T, tail []byte) string {
	t.Helper()
	var connections atomic.Int32
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		accept := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
		connection, buffered, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer connection.Close()
		_, _ = fmt.Fprintf(buffered, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\nSec-WebSocket-Protocol: traderspost.v1\r\n\r\n", base64.StdEncoding.EncodeToString(accept[:]))
		hello, _ := json.Marshal(helloFrame())
		_, _ = buffered.Write(append([]byte{0x81, 126, byte(len(hello) >> 8), byte(len(hello))}, hello...))
		if connections.Add(1) == 1 {
			_, _ = buffered.Write(tail)
			_ = buffered.Flush()
			return
		}
		_ = buffered.Flush()
		<-release
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })
	return "ws" + strings.TrimPrefix(server.URL, "http")
}

func TestAMessageCutOffByALostConnectionIsNotDelivered(t *testing.T) {
	part := `{"type":"order",`
	for name, tail := range map[string][]byte{
		"between two fragments":       append([]byte{0x01, byte(len(part))}, part...),
		"after the header of a frame": {0x81, 40},
		"inside a frame":              append([]byte{0x81, 40}, part...),
	} {
		t.Run(name, func(t *testing.T) {
			stream := NewStream(&fakeSessions{url: cutGateway(t, tail)}, TradingStream, append(newQuiet(), noJitter)...)
			hellos := 0
			seen, err := collect(t, stream, func(m StreamMessage) bool {
				if m.StreamType() == "hello" {
					hellos++
				}
				return hellos == 2
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, message := range seen {
				if unknown, ok := message.(*UnknownMessage); ok {
					t.Fatalf("a cut message was delivered: %q", unknown.Raw())
				}
			}
		})
	}
}

func TestAMessageThatIsNotJSONBeforeACloseFrameIsStillDelivered(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		if n == 1 {
			_ = conn.Write(ctx, websocket.MessageText, []byte("not json"))
			conn.Close(websocket.StatusGoingAway, "restart")
			return
		}
		<-ctx.Done()
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, TradingStream, append(newQuiet(), noJitter)...)
	seen, err := collect(t, stream, isType("undecodable"))
	if err != nil || seen[len(seen)-1].StreamType() != "undecodable" {
		t.Fatalf("want the message the gateway sent whole: %v %+v", err, seen)
	}
}

func TestAStreamAsksAgainWhenTheSessionAnswerCannotBeRead(t *testing.T) {
	for name, body := range map[string]string{"not JSON": "<html>Sign in</html>", "empty": "", "null": "null"} {
		served := answer(201, body)
		client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){served})
		waits, err := waitsOf(t, NewStream(client.Streaming, TradingStream, append(newQuiet(), noJitter)...), 2)
		if err != nil || len(waits) != 2 {
			t.Errorf("%s: want the session asked again, got waits %v and %v", name, waits, err)
		}
	}
}

func TestAStreamAsksAgainWhenTheSessionCallTimesOutAtTheServer(t *testing.T) {
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(408, `{"title":"Request Timeout","status":408}`)})
	waits, err := waitsOf(t, NewStream(client.Streaming, TradingStream, append(newQuiet(), noJitter)...), 2)
	if err != nil || len(waits) != 2 {
		t.Errorf("want the session asked again, got waits %v and %v", waits, err)
	}
}

func TestTheHandshakeOfAStreamHasADeadline(t *testing.T) {
	bounded := false
	dialer := func(ctx context.Context, _ string, _ *websocket.DialOptions) (StreamConn, *http.Response, error) {
		_, bounded = ctx.Deadline()
		return nil, nil, errors.New("no answer")
	}
	stream := NewStream(&fakeSessions{url: "ws://gateway.test"}, TradingStream, append(newQuiet(), WithStreamDialer(dialer))...)
	for message := range stream.Messages(context.Background()) {
		if _, ok := message.(*ReconnectingMessage); ok {
			break
		}
	}
	if !bounded {
		t.Fatal("the handshake has no deadline: a gateway that never answers holds the stream for ever")
	}
}

func TestAConnectionThatNeverSaidHelloDoesNotResetTheAttemptCount(t *testing.T) {
	server := newGateway(t, func(_ int, conn *websocket.Conn, _ context.Context) {
		_ = conn.Close(websocket.StatusGoingAway, "bye")
	})
	clock := &instantClock{from: time.Now(), step: 40 * time.Second}
	waits, err := waitsOf(t, NewStream(&fakeSessions{url: wsURL(server)}, TradingStream, append(quiet(clock), noJitter)...), 3)

	if err != nil || len(waits) != 3 || waits[2] <= waits[0] {
		t.Fatalf("want a growing wait, got %v and %v", waits, err)
	}
}

func TestAGoingAwayGoodbyeBeforeACleanCloseIsARestart(t *testing.T) {
	server := newGateway(t, func(_ int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		send(ctx, conn, map[string]any{"type": "goodbye", "reason": "going_away", "reconnect_after_ms": 1000, "ts": "2026-12-19T15:00:00Z"})
		_ = conn.Close(websocket.StatusGoingAway, "bye")
	})
	var reason StreamReason
	_, err := collect(t, NewStream(&fakeSessions{url: wsURL(server)}, TradingStream, quiet(&instantClock{})...), func(m StreamMessage) bool {
		r, ok := m.(*ReconnectingMessage)
		if ok {
			reason = r.Reason
		}
		return ok
	})

	if err != nil || reason != StreamReasonRestart {
		t.Fatalf("want %q, got %q and %v", StreamReasonRestart, reason, err)
	}
}

// The API takes an account id in upper case on a REST call, the gateway lists and matches them in lower case.
func TestAnAccountIDIsSubscribedInLowerCase(t *testing.T) {
	mine := StreamSubscription{Channels: []StreamChannel{StreamChannelOrders}, Accounts: []StreamAccountSelector{{ConnectionAccountID: "ACC-9A4C"}}}
	stream := NewStream(sessionsWithURL(), TradingStream)
	stream.Subscribe(mine)

	if got := stream.subs[0].sub.Accounts[0].ConnectionAccountID; got != "acc-9a4c" || mine.Accounts[0].ConnectionAccountID != "ACC-9A4C" {
		t.Fatalf("want the held id in lower case and the caller's untouched, got %q and %q", got, mine.Accounts[0].ConnectionAccountID)
	}
}
