package traderspost

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// link is what one connection of a test gateway does: the accounts its hello lists (`id` or `id/mode`), and what it sends once it has
// read the subscriptions, the last of which is always the one with the id "end".
type link struct {
	listed []string
	after  []map[string]any
}

func accountRefs(ids ...string) []map[string]any {
	refs := []map[string]any{}
	for _, id := range ids {
		account, mode, found := strings.Cut(id, "/")
		if !found {
			mode = "live"
		}
		refs = append(refs, map[string]any{"connection_account_id": account, "mode": mode})
	}
	return refs
}

func changed(removed, added []string) map[string]any {
	return map[string]any{"type": "access.changed", "removed": accountRefs(removed...), "added": accountRefs(added...), "grant_version": 2, "ts": "2026-12-19T15:00:00Z"}
}

// sentOn runs a stream of the subscriptions over the connections and answers what each connection was sent, up to the "end" one.
func sentOn(t *testing.T, subscriptions []StreamSubscription, links ...link) ([][]map[string]any, []StreamMessage) {
	t.Helper()
	received := make(chan []map[string]any, len(links))
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		if n > len(links) {
			return
		}
		now := links[n-1]
		send(ctx, conn, map[string]any{"type": "hello", "ts": "2026-12-19T15:00:00Z", "session_id": "ses_1", "expires_at": time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano), "accounts": accountRefs(now.listed...)})
		var ops []map[string]any
		read := func() map[string]any {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return nil
			}
			var command map[string]any
			_ = json.Unmarshal(data, &command)
			return command
		}
		for {
			command := read()
			if command == nil {
				return
			}
			ops = append(ops, command)
			send(ctx, conn, map[string]any{"type": "subscribed", "id": command["id"], "subscription_id": "sub_" + command["id"].(string), "ts": "2026-12-19T15:00:00Z"})
			if command["id"] == "end" {
				break
			}
		}
		for _, message := range now.after {
			send(ctx, conn, message)
		}
		if n == len(links) {
			send(ctx, conn, map[string]any{"type": "pong", "id": "done", "ts": "2026-12-19T15:00:00Z"})
			for command := read(); command != nil; command = read() {
				ops = append(ops, command)
				if command["id"] == "after" {
					send(ctx, conn, map[string]any{"type": "subscribed", "id": "after", "subscription_id": "sub_after", "ts": "2026-12-19T15:00:00Z"})
					break
				}
			}
			received <- ops
			<-ctx.Done()
			return
		}
		received <- ops
		conn.Close(websocket.StatusGoingAway, "restart")
	})
	options := append(newQuiet(), noJitter)
	for _, subscription := range append(subscriptions, StreamSubscription{ID: "end", Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"END"}}) {
		options = append(options, WithStreamSubscription(subscription))
	}
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, options...)
	var sent [][]map[string]any
	done := false
	seen, err := collect(t, stream, func(m StreamMessage) bool {
		if m.StreamType() == "pong" && !done {
			done = true
			stream.Subscribe(StreamSubscription{ID: "after", Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"AFTER"}})
		}
		m2, subscribed := m.(*SubscribedMessage)
		return done && subscribed && m2.ID == "after"
	})
	if err != nil {
		t.Fatal(err)
	}
	// The last connection records after it has answered, so the stream can be done before the record is there: it is waited for.
	for range links {
		select {
		case ops := <-received:
			sent = append(sent, ops)
		case <-time.After(10 * time.Second): // only so that a connection that never comes fails here
			t.Fatalf("want %d connections, got %v", len(links), sent)
		}
	}
	return sent, seen
}

// filters is the `accounts` and `sources` of each command by id, the sentinels aside.
func filters(ops []map[string]any) map[string]string {
	found := map[string]string{}
	for _, op := range ops {
		if op["id"] == "end" || op["id"] == "after" {
			continue
		}
		rest := map[string]any{}
		for _, key := range []string{"accounts", "sources"} {
			if value, ok := op[key]; ok {
				rest[key] = value
			}
		}
		encoded, _ := json.Marshal(rest)
		found[op["id"].(string)] = string(encoded)
	}
	return found
}

func selectors(ids ...string) []StreamAccountSelector {
	list := []StreamAccountSelector{}
	for _, id := range ids {
		list = append(list, StreamAccountSelector{ConnectionAccountID: id})
	}
	return list
}

func orders(id string, accounts ...string) StreamSubscription {
	subscription := TradingSubscription()
	subscription.ID = id
	if len(accounts) > 0 {
		subscription.Accounts = selectors(accounts...)
	}
	return subscription
}

func TestARemovedAccountIsNotSentAgain(t *testing.T) {
	sourced := StreamSubscription{ID: "sourced", Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"AAPL"}, Accounts: selectors("gone"), Sources: []string{"massive"}}
	named := orders("named", "kept", "gone")
	quotes := StreamSubscription{ID: "quotes", Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"SPY"}, Accounts: selectors("kept")}
	sent, _ := sentOn(t, []StreamSubscription{named, orders("all"), sourced, orders("only", "gone"), quotes},
		link{listed: []string{"kept", "gone"}, after: []map[string]any{changed([]string{"gone"}, nil), changed(nil, []string{"gone"})}},
		link{listed: []string{"kept", "gone"}})

	want := map[string]string{"named": `{"accounts":["kept"]}`, "all": `{}`, "sourced": `{"sources":["massive"]}`, "quotes": `{"accounts":["kept"]}`}
	if got := filters(sent[1]); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if len(named.Accounts) != 2 || named.Accounts[1].ConnectionAccountID != "gone" {
		t.Fatalf("the caller's subscription changed: %v", named.Accounts)
	}
}

func TestAnAccountStillListedInAnotherModeStays(t *testing.T) {
	sent, _ := sentOn(t, []StreamSubscription{orders("named", "both")},
		link{listed: []string{"both/live", "both/paper"}, after: []map[string]any{changed([]string{"both/paper"}, nil)}},
		link{listed: []string{"both/live"}})
	if got := filters(sent[1]); got["named"] != `{"accounts":["both"]}` {
		t.Fatalf("got %v", got)
	}
}

func TestAnAccountRemovedWhileDisconnectedIsLeftOutAtHello(t *testing.T) {
	sent, _ := sentOn(t, []StreamSubscription{orders("named", "kept", "gone", "stranger"), orders("only", "gone")},
		link{listed: []string{"kept", "gone"}},
		link{listed: []string{"kept"}},
		link{listed: []string{"kept", "gone"}})

	// A subscription that would be left with nothing is sent as it was once, so that the refusal says why, and is then given up.
	want := []map[string]string{
		{"named": `{"accounts":["kept","stranger"]}`, "only": `{"accounts":["gone"]}`},
		{"named": `{"accounts":["kept","stranger"]}`},
	}
	for i, filtered := range want {
		if got := filters(sent[i+1]); !reflect.DeepEqual(got, filtered) {
			t.Fatalf("connection %d: got %v, want %v", i+2, got, filtered)
		}
	}
}

func TestASubscribeThatReachedTheGatewayAfterTheChangeIsSentOnceMoreNarrowed(t *testing.T) {
	refused := func(id string) map[string]any {
		return map[string]any{"type": "error", "id": id, "code": "not_found", "message": "unknown account", "ts": "2026-12-19T15:00:00Z"}
	}
	g := make(chan map[string]any, 8)
	gateway := newGateway(t, func(_ int, conn *websocket.Conn, ctx context.Context) {
		send(ctx, conn, map[string]any{"type": "hello", "ts": "2026-12-19T15:00:00Z", "accounts": accountRefs("kept", "gone")})
		for n := 0; ; n++ {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var command map[string]any
			_ = json.Unmarshal(data, &command)
			g <- command
			switch n {
			case 1: // both subscribes read
				send(ctx, conn, changed([]string{"gone"}, nil))
				send(ctx, conn, refused("named"))
				send(ctx, conn, refused("only"))
			case 2:
				send(ctx, conn, map[string]any{"type": "subscribed", "id": command["id"], "subscription_id": "sub_1", "ts": "2026-12-19T15:00:00Z"})
			}
		}
	})
	stream := NewStream(&fakeSessions{url: wsURL(gateway)}, TradingStream, append(newQuiet(), WithStreamSubscription(orders("named", "kept", "gone")), WithStreamSubscription(orders("only", "gone")))...)
	seen, err := collect(t, stream, isType("subscribed"))
	var refusal *StreamSubscriptionRefusedError
	if err != nil || errors.As(err, &refusal) {
		t.Fatalf("a refusal the change explains is not reported: %v", err)
	}
	for _, m := range seen {
		if m.StreamType() == "error" {
			t.Fatalf("a refusal the change explains is not delivered: %+v", m)
		}
	}
	<-g
	<-g
	if got := filters([]map[string]any{<-g}); got["named"] != `{"accounts":["kept"]}` || len(g) != 0 {
		t.Fatalf("got %v and %d more", got, len(g))
	}
}

func TestWhatTheCallerChangesAfterwardsIsNotSubscribed(t *testing.T) {
	mode := TradingModeLive
	subscription := func() StreamSubscription {
		return StreamSubscription{
			Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"AAPL"}, Accounts: []StreamAccountSelector{{ConnectionAccountID: "a", Mode: &mode}},
			Sources: []string{"massive"}, AssetClasses: []AssetClass{"stocks"}, Events: []string{"filled"},
		}
	}
	optioned, added := subscription(), subscription()
	stream := NewStream(&fakeSessions{}, MarketStream, WithStreamSubscription(optioned))
	option := WithStreamSubscription(optioned)
	stream.Subscribe(added)
	want := []string{encoded(t, stream.subs[0].sub.command("s")), encoded(t, stream.subs[1].sub.command("s"))}

	for _, changed := range []StreamSubscription{optioned, added} {
		changed.Channels[0], changed.Symbols[0], changed.Sources[0], changed.AssetClasses[0], changed.Events[0] = "orders", "TSLA", "other", "crypto", "canceled"
		changed.Accounts[0].ConnectionAccountID = "b"
	}
	mode = TradingModePaper

	late := NewStream(&fakeSessions{}, MarketStream, option)
	for i, got := range []string{encoded(t, stream.subs[0].sub.command("s")), encoded(t, stream.subs[1].sub.command("s")), encoded(t, late.subs[0].sub.command("s"))} {
		if got != want[0] || want[1] != want[0] {
			t.Fatalf("subscription %d is now %s, it was %s", i, got, want[0])
		}
	}
}

func encoded(t *testing.T, command map[string]any) string {
	t.Helper()
	text, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	return string(text)
}

func TestASelectorWithAModeGoesWithThatModeAndOneWithoutStaysWhileAModeIsListed(t *testing.T) {
	live, paper := TradingModeLive, TradingModePaper
	named := orders("named")
	named.Accounts = []StreamAccountSelector{{ConnectionAccountID: "a", Mode: &live}, {ConnectionAccountID: "b"}}
	other := orders("other")
	other.Accounts = []StreamAccountSelector{{ConnectionAccountID: "a", Mode: &paper}}
	listed := []string{"a/live", "a/paper", "b"}
	for name, after := range map[string][]map[string]any{"access.changed": {changed([]string{"a/live"}, nil)}, "while disconnected": nil} {
		t.Run(name, func(t *testing.T) {
			sent, _ := sentOn(t, []StreamSubscription{named, orders("unmoded", "a"), other},
				link{listed: listed, after: after},
				link{listed: []string{"a/paper", "b"}})
			want := map[string]string{"named": `{"accounts":["b"]}`, "unmoded": `{"accounts":["a"]}`, "other": `{"accounts":[{"connection_account_id":"a","mode":"paper"}]}`}
			if got := filters(sent[1]); !reflect.DeepEqual(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}
