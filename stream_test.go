package traderspost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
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
		select {
		case ops <- command:
		default:
		}
		switch command["op"] {
		case "subscribe":
			send(ctx, conn, map[string]any{"type": "subscribed", "id": command["id"], "subscription_id": "sub_1", "channels": command["channels"], "accounts": []any{}, "ts": "2026-12-19T15:00:00Z"})
		case "ping":
			send(ctx, conn, map[string]any{"type": "pong", "id": command["id"], "ts": "2026-12-19T15:00:00Z"})
		case "reauthorize":
			send(ctx, conn, map[string]any{"type": "reauthorized", "id": command["id"], "expires_at": time.Now().Add(time.Hour).UTC().Format(time.RFC3339), "ts": "2026-12-19T15:00:00Z"})
		}
	}
}

type fakeSessions struct {
	url   string
	opens atomic.Int32
	err   error
}

func (f *fakeSessions) Open(_ context.Context, _ *CreateStreamingSessionInput) (*StreamingSession, error) {
	n := f.opens.Add(1)
	if f.err != nil {
		return nil, f.err
	}
	endpoint := &StreamingEndpoint{Url: f.url, Ticket: "ticket-" + string(rune('0'+n))}
	return &StreamingSession{Subprotocol: "traderspost.v1", Endpoints: StreamingEndpoints{Market: endpoint, Trading: endpoint}}, nil
}

func wsURL(g *gateway) string { return "ws" + strings.TrimPrefix(g.server.URL, "http") }

// scaledClock runs time faster than real time and records the durations it was asked to wait.
type scaledClock struct {
	factor int64
	once   sync.Once
	start  time.Time
	mu     sync.Mutex
	waits  []time.Duration
}

func (c *scaledClock) Now() time.Time {
	c.once.Do(func() { c.start = time.Now() })
	return c.start.Add(time.Since(c.start) * time.Duration(c.factor))
}
func (c *scaledClock) After(d time.Duration) (<-chan time.Time, func()) {
	c.mu.Lock()
	c.waits = append(c.waits, d)
	c.mu.Unlock()
	timer := time.NewTimer(d / time.Duration(c.factor))
	return timer.C, func() { timer.Stop() }
}
func (c *scaledClock) asked(d time.Duration) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, w := range c.waits {
		if w >= d {
			return true
		}
	}
	return false
}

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
	stream := NewStream(sessions, MarketStream, noJitter, WithStreamClock(&scaledClock{factor: 1000}), WithStreamSubscription(QuoteSubscription("AAPL")))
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
	pinged := make(chan struct{}, 4)
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		if n == 1 { // reads the pings and never answers
			for {
				if _, _, err := conn.Read(ctx); err != nil {
					return
				}
				pinged <- struct{}{}
			}
		}
		<-ctx.Done()
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, noJitter, WithStreamClock(&scaledClock{factor: 1000}), WithStreamTimings(10*time.Second, 40*time.Second, time.Minute))
	hellos := 0
	_, err := collect(t, stream, func(m StreamMessage) bool {
		if m.StreamType() == "hello" {
			hellos++
		}
		return hellos == 2
	})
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
	stream := NewStream(sessions, TradingStream, WithStreamClock(&scaledClock{factor: 1000}), WithStreamTimings(time.Hour, time.Hour, 3*time.Minute))
	_, err := collect(t, stream, isType("reauthorized"))
	if err != nil {
		t.Fatal(err)
	}
	var reauthorize map[string]any
	for len(ops) > 0 {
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
		options := append([]StreamOption{noJitter, WithStreamClock(&scaledClock{factor: 1000})}, c.options...)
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
			send(ctx, conn, map[string]any{"type": "goodbye", "reason": "restart", "reconnect_after_ms": 4000, "ts": "2026-12-19T15:00:00Z"})
			conn.Close(websocket.StatusGoingAway, "restart")
			return
		}
		<-ctx.Done()
	})
	clock := &scaledClock{factor: 1000}
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, WithStreamJitter(func() float64 { return 0.5 }), WithStreamClock(clock))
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
		send(ctx, conn, map[string]any{"type": "goodbye", "reason": "restart", "reconnect_after_ms": 600000, "ts": "2026-12-19T15:00:00Z"})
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
	select {
	case err := <-finished:
		if err != nil {
			t.Fatalf("a closed stream ends without an error, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the wait for the reconnect was not interrupted by Close")
	}
}

func TestAnUnknownMessageTypeAndGarbageAreDeliveredAsUnknownAndTheStreamGoesOn(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		send(ctx, conn, map[string]any{"type": "from.the.future", "ts": "2026-12-19T15:00:00Z", "x": 1})
		_ = conn.Write(ctx, websocket.MessageText, []byte("not json"))
		send(ctx, conn, map[string]any{"type": "account.status", "ts": "2026-12-19T15:00:00Z", "connection_account_id": "acc-1", "mode": "live", "broker_slug": "tradovate", "platform_broker_slug": "tradovate", "channel": "orders", "state": "some_new_state"})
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
	time.Sleep(0)
	var snapshot *SnapshotMessage
	quotes := 0
	first := true
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if first { // let the gateway fill the queue while the consumer sleeps
			first = false
			time.Sleep(300 * time.Millisecond)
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
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, noJitter, WithStreamClock(&scaledClock{factor: 1000}))
	seen, err := collect(t, stream, isType("hello"))
	if err != nil {
		t.Fatal(err)
	}
	reconnecting := seen[0].(*ReconnectingMessage)
	if reconnecting.Wait != 7*time.Second || strings.Contains(reconnecting.Err.Error(), "ticket") {
		t.Fatalf("want a 7 second wait and an error without the ticket, got %v %v", reconnecting.Wait, reconnecting.Err)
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
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, noJitter, WithStreamClock(&scaledClock{factor: 1000}))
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
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, noJitter, WithStreamClock(&scaledClock{factor: 1000}),
		WithStreamSubscription(StreamSubscription{ID: "mine", Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"AAPL"}}))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	other := ""
	reconnected := false
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		switch m := message.(type) {
		case *SubscribedMessage:
			if m.ID == "mine" && other == "" {
				other = stream.Subscribe(StreamSubscription{Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"MSFT"}})
			} else if m.ID == other {
				if !stream.Unsubscribe("mine") || stream.Unsubscribe("mine") || stream.Unsubscribe("nope") {
					t.Fatal("Unsubscribe must answer true once, then false")
				}
			}
		case *ConnectedMessage:
			reconnected = reconnected || m.Reconnected
		}
		if reconnected {
			break
		}
	}
	var seen []string
loop:
	for {
		select {
		case command := <-ops:
			seen = append(seen, fmt.Sprint(command["op"], ":", command["id"]))
		case <-time.After(200 * time.Millisecond):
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
	t.Setenv(GatewayURLEnvironmentVariable, wsURL(g))
	if _, err := collect(t, NewStream(sessions, TradingStream), isType("hello")); err != nil {
		t.Fatalf("the environment variable was not used: %v", err)
	}
	if _, err := collect(t, NewStream(sessions, MarketStream, WithStreamGatewayURL("wss://relay.internal/with/a/path")), isType("hello")); !errors.Is(err, ErrStreamGatewayURL) {
		t.Fatalf("want ErrStreamGatewayURL, got %v", err)
	}
}

// realFrames are the frames of a real paper account on the trading and market endpoints (ids replaced): the gateway of these tests
// replays them, so the decoder is checked against what the gateway sends and not against what the SDK expects.
func realFrames(t *testing.T) []map[string]any {
	t.Helper()
	raw, err := os.ReadFile("testdata/real_frames.json")
	if err != nil {
		t.Fatal(err)
	}
	var frames []map[string]any
	if err := json.Unmarshal(raw, &frames); err != nil {
		t.Fatal(err)
	}
	return frames
}

func TestRealFramesDecodeThroughTheDecoder(t *testing.T) {
	counts := map[string]int{}
	for _, frame := range realFrames(t) {
		encoded, _ := json.Marshal(frame)
		switch m := decodeStreamMessage(encoded).(type) {
		case *OrderMessage:
			counts["order:"+string(m.Event)]++
			if m.Data.Id == nil || m.Data.Symbol != "BTC-USD" || m.Data.Status == "" || m.Data.Quantity == "" || m.Seq == 0 || m.Stream != StreamChannelOrders {
				t.Fatalf("order %s not decoded from data: %+v", m.Event, m)
			}
			if m.ConnectionAccountID == "" || m.Mode != TradingModePaper || m.BrokerSlug != "alpaca" || len(m.Subscriptions) != 1 || m.Ts.IsZero() {
				t.Fatalf("order %s lost the account or the envelope: %+v", m.Event, m)
			}
			if m.Event == OrderEventFilled && (m.Fill == nil || m.Fill.Quantity == "" || m.Fill.Price == "" || m.Fill.ExecutionID == "" || m.Data.FilledQuantity != m.Fill.Quantity) {
				t.Fatalf("a filled order carries its fill: %+v", m)
			}
			if m.Event == OrderEventCreated && m.Fill != nil {
				t.Fatalf("a created order has no fill: %+v", m.Fill)
			}
		case *PositionMessage:
			counts["position"]++
			if m.Data.Symbol != "BTC-USD" || m.Data.Quantity == "" || m.Data.Side != PositionSideLong || m.ConnectionAccountID == "" || m.Stream != StreamChannelPositions {
				t.Fatalf("position not decoded from data: %+v", m)
			}
			if m.Data.Closed {
				counts["position:closed"]++
				if m.Data.Quantity != "0" {
					t.Fatalf("a closed position has no quantity: %+v", m.Data)
				}
			}
			if m.Data.AverageEntryPrice != nil {
				t.Fatalf("the real frames carry a null average entry price: %v", *m.Data.AverageEntryPrice)
			}
		case *SnapshotMessage:
			counts["snapshot:"+string(m.Stream)]++
			if m.ConnectionAccountID == "" || m.Reason != SnapshotSubscribe || m.Parts != 1 {
				t.Fatalf("snapshot lost its envelope: %+v", m)
			}
			if m.Stream == StreamChannelOrders && (len(m.Orders) == 0 || m.Orders[0].Symbol == "") {
				t.Fatalf("orders snapshot has no orders: %+v", m)
			}
			if m.Stream == StreamChannelPositions && (len(m.Positions) != 1 || m.Positions[0].AverageEntryPrice == "" || m.Positions[0].UnrealizedPl == "" || m.Positions[0].MarketValue == "") {
				t.Fatalf("positions snapshot has no positions: %+v", m.Positions)
			}
		case *QuoteMessage:
			counts["quote"]++
			if m.Data.Symbol != "BTC-USD" || m.Data.Bid == nil || m.Source.BrokerSlug != "crypto-com" {
				t.Fatalf("quote not decoded: %+v", m)
			}
		default:
			t.Fatalf("a real %v frame decoded to %T", frame["type"], m)
		}
	}
	for _, want := range []string{"order:created", "order:updated", "order:replaced", "order:canceled", "order:filled", "position", "position:closed", "snapshot:orders", "snapshot:positions", "quote"} {
		if counts[want] == 0 {
			t.Fatalf("no real %s frame was decoded: %v", want, counts)
		}
	}
}

func TestRealFramesReachAStreamInOrder(t *testing.T) {
	frames := realFrames(t)
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		for _, frame := range frames {
			send(ctx, conn, frame)
		}
		<-ctx.Done()
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, TradingStream)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var seen []string
	for message, err := range stream.Messages(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		switch message.(type) {
		case *OrderMessage, *PositionMessage, *SnapshotMessage, *QuoteMessage:
			seen = append(seen, message.StreamType())
		case *UnknownMessage:
			t.Fatalf("a real frame reached the stream as unknown: %s", message.Raw())
		}
		if len(seen) == len(frames) {
			break
		}
	}
	for i, frame := range frames {
		if seen[i] != frame["type"] {
			t.Fatalf("message %d: want %v, got %v", i, frame["type"], seen[i])
		}
	}
}
