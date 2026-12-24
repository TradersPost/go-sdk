package traderspost

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
)

// pacedClock is time that passes only while the stream waits for it: a wait of up to two seconds ends at once and moves the time on by
// its length, the others do not end. With hold set, no wait ends.
type pacedClock struct {
	mu   sync.Mutex
	now  time.Time
	hold bool
}

func (c *pacedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *pacedClock) After(d time.Duration) (<-chan time.Time, func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fired := make(chan time.Time, 1)
	if d <= 2*time.Second && !c.hold {
		c.now = c.now.Add(d)
		fired <- c.now
	}
	return fired, func() {}
}

// limitedGateway keeps the gateway's limits on the time of the clock: 20 commands at once, then 10 a second, a refusal for every
// command beyond that. One is one connection.
type limitedGateway struct {
	clock StreamClock
	// accounts are what the hello of the n-th connection lists, from 1; nil lists none.
	accounts func(n int) []map[string]any

	mu       sync.Mutex
	conns    []*limitedConn
	refused  int
	commands []string // "connection op id accounts" of every command that was written
	failOnce string   // the next write of this id fails
}

type limitedConn struct {
	gateway *limitedGateway
	frames  chan []byte
	drop    chan struct{}
	tokens  float64
	last    time.Time
	held    map[string]bool // the subscriptions the gateway holds, under gateway.mu
}

func (g *limitedGateway) dial(context.Context, string, *websocket.DialOptions) (StreamConn, *http.Response, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	conn := &limitedConn{gateway: g, frames: make(chan []byte, 1000), drop: make(chan struct{}), tokens: 20, last: g.clock.Now(), held: map[string]bool{}}
	g.conns = append(g.conns, conn)
	accounts := []map[string]any{}
	if g.accounts != nil {
		accounts = g.accounts(len(g.conns))
	}
	conn.send(map[string]any{"type": "hello", "session_id": "ses_1", "expires_at": "2030-01-01T00:00:00Z", "accounts": accounts})
	return conn, nil, nil
}

func (c *limitedConn) send(message map[string]any) {
	message["ts"] = "2026-12-19T15:00:00Z"
	encoded, _ := json.Marshal(message)
	c.frames <- encoded
}

func (c *limitedConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	select {
	case data := <-c.frames:
		return websocket.MessageText, data, nil
	case <-c.drop:
		return 0, nil, fmt.Errorf("dropped")
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
}

func (c *limitedConn) Write(_ context.Context, _ websocket.MessageType, data []byte) error {
	var command struct {
		Op             string `json:"op"`
		ID             string `json:"id"`
		SubscriptionID string `json:"subscription_id"`
		Accounts       any    `json:"accounts"`
	}
	_ = json.Unmarshal(data, &command)
	g := c.gateway
	g.mu.Lock()
	defer g.mu.Unlock()
	if command.Op == "ping" {
		return nil
	}
	if command.ID == g.failOnce {
		g.failOnce = ""
		return fmt.Errorf("write failed")
	}
	for number, conn := range g.conns {
		if conn == c {
			g.commands = append(g.commands, fmt.Sprint(number+1, " ", command.Op, " ", command.ID, " ", command.Accounts))
		}
	}
	now := g.clock.Now()
	c.tokens, c.last = min(20, c.tokens+now.Sub(c.last).Seconds()*10), now
	if c.tokens < 1 {
		g.refused++
		c.send(map[string]any{"type": "error", "id": command.ID, "code": "limit_exceeded", "message": "Too many commands. Slow down."})
		return nil
	}
	c.tokens--
	switch command.Op {
	case "subscribe":
		c.held["sub_"+command.ID] = true
		c.send(map[string]any{"type": "subscribed", "id": command.ID, "subscription_id": "sub_" + command.ID})
	case "unsubscribe":
		delete(c.held, command.SubscriptionID)
		c.send(map[string]any{"type": "unsubscribed", "id": command.ID, "subscription_id": command.SubscriptionID})
	}
	return nil
}

func (c *limitedConn) CloseNow() error { return nil }

func (g *limitedGateway) state() (conns, refused, held int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.conns), g.refused, len(g.conns[len(g.conns)-1].held)
}

func limitedStream(n int, hold bool) (*limitedGateway, *Stream, []string) {
	clock := &pacedClock{now: time.Date(2026, 12, 19, 15, 0, 0, 0, time.UTC), hold: hold}
	gateway := &limitedGateway{clock: clock}
	stream := NewStream(&fakeSessions{url: "ws://gateway.test"}, MarketStream, WithStreamDialer(gateway.dial), WithStreamClock(clock), noJitter)
	var ids []string
	for i := range n {
		ids = append(ids, stream.Subscribe(QuoteSubscription(fmt.Sprintf("S%d", i))))
	}
	return gateway, stream, ids
}

// each reads the stream until on answers false, or the stream ends.
func each(t *testing.T, stream *Stream, on func(StreamMessage) bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second) // a stream that hangs fails the test instead of the run
	defer cancel()
	for message := range stream.Messages(ctx) {
		if message != nil && !on(message) {
			stream.Close()
		}
	}
	if ctx.Err() != nil {
		t.Fatal("the stream did not get there")
	}
}

func TestMoreSubscriptionsThanTheGatewayTakesAtOnceAllArriveAtEveryConnect(t *testing.T) {
	for _, n := range []int{25, 100} {
		gateway, stream, _ := limitedStream(n, false)
		subscribed := 0
		each(t, stream, func(message StreamMessage) bool {
			switch message.StreamType() {
			case "subscribed":
				subscribed++
				if subscribed == n {
					close(gateway.conns[0].drop)
				}
			case "error":
				return false
			}
			return subscribed < 2*n
		})
		if conns, refused, held := gateway.state(); conns != 2 || refused != 0 || held != n || subscribed != 2*n {
			t.Errorf("%d: want all of them on both connections and none refused, got %d connections, %d refused, %d held, %d subscribed", n, conns, refused, held, subscribed)
		}
	}
}

func TestSubscriptionsWithdrawnAtOnceAreAllWithdrawnAtTheGateway(t *testing.T) {
	gateway, stream, ids := limitedStream(18, false)
	subscribed, unsubscribed := 0, 0
	each(t, stream, func(message StreamMessage) bool {
		switch message.StreamType() {
		case "subscribed":
			if subscribed++; subscribed == 18 {
				for _, id := range ids {
					stream.Unsubscribe(id)
				}
			}
		case "unsubscribed":
			unsubscribed++
		case "error":
			return false
		}
		return unsubscribed < 18
	})
	if _, refused, held := gateway.state(); refused != 0 || held != 0 || unsubscribed != 18 {
		t.Errorf("want all withdrawn, got %d refused, %d still held, %d answered", refused, held, unsubscribed)
	}
}

func TestAStreamReadsAndClosesWhileCommandsWait(t *testing.T) {
	gateway, stream, _ := limitedStream(25, true)
	subscribed, quoted := 0, false
	each(t, stream, func(message StreamMessage) bool {
		switch message.StreamType() {
		case "subscribed":
			if subscribed++; subscribed == 15 {
				gateway.conns[0].send(map[string]any{"type": "quote", "symbol": "S0"})
			}
		case "quote":
			quoted = true
		}
		return !quoted
	})
	if _, refused, held := gateway.state(); !quoted || refused != 0 || held != 15 {
		t.Errorf("want 15 subscribed and the quote read while the others wait, got quoted %v, %d refused, %d held", quoted, refused, held)
	}
}

// written are the commands of connection n whose id is one of ids, as "op id accounts".
func (g *limitedGateway) written(n int, ids ...string) (found []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, command := range g.commands {
		number, rest, _ := strings.Cut(command, " ")
		if number == fmt.Sprint(n) && slices.Contains(ids, strings.Fields(rest)[1]) {
			found = append(found, rest)
		}
	}
	return found
}

// onFakeTime runs a stream of the subscriptions in a synctest bubble, on the clock of the bubble.
func onFakeTime(t *testing.T, gateway *limitedGateway, subscriptions []StreamSubscription, test func()) {
	t.Helper()
	gateway.clock = systemClock{}
	stream := NewStream(&fakeSessions{url: "ws://gateway.test"}, TradingStream, WithStreamDialer(gateway.dial), noJitter)
	for _, subscription := range subscriptions {
		stream.Subscribe(subscription)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range stream.Messages(context.Background()) {
		}
	}()
	test()
	stream.Close()
	<-done
}

func TestASubscriptionThatWaitsForItsTurnIsNarrowedByAccessChanged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var subscriptions []StreamSubscription
		for i := range commandBurst {
			subscriptions = append(subscriptions, orders(fmt.Sprintf("q%d", i), "a", "b"))
		}
		subscriptions = append(subscriptions, orders("both", "a", "b"), orders("onlyA", "a"))
		gateway := &limitedGateway{accounts: func(int) []map[string]any { return accountRefs("a", "b") }}
		onFakeTime(t, gateway, subscriptions, func() {
			synctest.Wait()
			gateway.conns[0].send(changed([]string{"a"}, nil))
			time.Sleep(time.Second)
			synctest.Wait()

			want := []string{"subscribe both [b]"}
			if got := gateway.written(1, "both", "onlyA"); !slices.Equal(got, want) {
				t.Errorf("want %q, got %q", want, got)
			}
		})
	})
}

// An account that was taken away while disconnected and is back before the subscription naming it was written keeps it.
func TestASubscriptionWhoseAccountComesBackWhileItWaitsIsSentAgainOnTheNextConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var subscriptions []StreamSubscription
		for i := range commandBurst {
			subscriptions = append(subscriptions, orders(fmt.Sprintf("q%d", i), "b"))
		}
		subscriptions = append(subscriptions, orders("onlyA", "a"))
		gateway := &limitedGateway{accounts: func(n int) []map[string]any {
			if n == 2 {
				return accountRefs("b")
			}
			return accountRefs("a", "b")
		}}
		onFakeTime(t, gateway, subscriptions, func() {
			time.Sleep(5 * time.Second)
			synctest.Wait()
			close(gateway.conns[0].drop)
			for conns, _, _ := gateway.state(); conns < 2; conns, _, _ = gateway.state() {
				time.Sleep(10 * time.Millisecond)
			}
			synctest.Wait()
			gateway.conns[1].send(changed(nil, []string{"a"}))
			time.Sleep(5 * time.Second)
			synctest.Wait()
			close(gateway.conns[1].drop)
			time.Sleep(10 * time.Second)
			synctest.Wait()

			if got := gateway.written(3, "onlyA"); len(got) != 1 {
				t.Errorf("want it sent on the third connection, got %q", got)
			}
		})
	})
}

// It is sent so that its refusal says why it is given up: a write that fails must not drop it unsaid.
func TestASubscriptionToBeGivenUpIsKeptWhenItsSubscribeCannotBeWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gateway := &limitedGateway{accounts: func(n int) []map[string]any {
			if n == 1 {
				return accountRefs("a", "b")
			}
			return accountRefs("b")
		}}
		onFakeTime(t, gateway, []StreamSubscription{orders("onlyA", "a"), orders("other", "b")}, func() {
			synctest.Wait()
			gateway.mu.Lock()
			gateway.failOnce = "onlyA"
			gateway.mu.Unlock()
			close(gateway.conns[0].drop)
			time.Sleep(10 * time.Second)
			synctest.Wait()

			if got := gateway.written(3, "onlyA"); len(got) != 1 {
				t.Errorf("want it sent on the next connection, got %q of %q", got, gateway.commands)
			}
		})
	})
}
