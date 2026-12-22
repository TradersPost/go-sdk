package traderspost

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func rotating(tokens ...string) (func(context.Context) (string, error), *atomic.Int32) {
	var calls atomic.Int32
	return func(context.Context) (string, error) {
		n := int(calls.Add(1))
		return tokens[min(n, len(tokens))-1], nil
	}, &calls
}

func TestATokenProviderIsAskedBeforeEveryRequest(t *testing.T) {
	provider, calls := rotating("first", "second")
	recorder := &recorder{script: []func(http.ResponseWriter, *http.Request){answer(404, problem(404, "not_found", "")), answer(404, problem(404, "not_found", ""))}}
	server := httptest.NewServer(recorder)
	t.Cleanup(server.Close)
	t.Setenv(TokenEnvironmentVariable, "from-env")
	client, err := NewClient(WithTokenProvider(provider), WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = client.Account.Get(context.Background())
	_, _ = client.Account.Get(context.Background())
	seen := recorder.seen()
	if calls.Load() != 2 || seen[0].Header.Get("Authorization") != "Bearer first" || seen[1].Header.Get("Authorization") != "Bearer second" {
		t.Fatalf("want one call of the provider per request, got %d calls", calls.Load())
	}
}

func TestExactlyOneOfATokenAndATokenProvider(t *testing.T) {
	provider, _ := rotating("first")
	for name, options := range map[string][]Option{
		"both":    {WithToken("t"), WithTokenProvider(provider)},
		"neither": {},
		"nil":     {WithTokenProvider(nil)},
	} {
		t.Setenv(TokenEnvironmentVariable, "")
		if _, err := NewClient(options...); !errors.Is(err, ErrConfiguration) {
			t.Errorf("%s: want a configuration error, got %v", name, err)
		}
	}
}

func TestAFailedProviderFailsTheCallBeforeAnythingIsSent(t *testing.T) {
	refused := errors.New("the refresh was refused")
	for name, c := range map[string]struct {
		token string
		err   error
	}{"error": {"secret-token", refused}, "empty": {"  ", nil}, "not a header": {"secret-token\x01x", nil}} {
		recorder := &recorder{}
		server := httptest.NewServer(recorder)
		t.Cleanup(server.Close)
		client, err := NewClient(WithBaseURL(server.URL), WithTokenProvider(func(context.Context) (string, error) { return c.token, c.err }))
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.Orders.Create(context.Background(), "account", CreateOrderInput{}, nil)
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.OutcomeUnknown() || apiErr.Retryable() || apiErr.Kind() != ErrConfiguration {
			t.Fatalf("%s: want a configuration error with a known outcome, got %v", name, err)
		}
		if c.err != nil && !errors.Is(err, refused) {
			t.Fatalf("%s: the provider's error is not the cause: %v", name, err)
		}
		if strings.Contains(fmt.Sprintf("%v %+v %#v", err, err, client), "secret-token") || len(recorder.seen()) != 0 {
			t.Fatalf("%s: the token was shown or a request was sent", name)
		}
	}
}

func TestAProviderTokenDoesNotFollowARedirectToAnotherHost(t *testing.T) {
	var elsewhere atomic.Value
	other := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { elsewhere.Store(r.Header.Get("Authorization")) }))
	t.Cleanup(other.Close)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, strings.Replace(other.URL, "127.0.0.1", "localhost", 1), http.StatusFound)
	}))
	t.Cleanup(server.Close)
	provider, _ := rotating("secret-token")
	client, err := NewClient(WithBaseURL(server.URL), WithTokenProvider(provider))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = client.Account.Get(context.Background())
	if got, _ := elsewhere.Load().(string); got != "" {
		t.Fatalf("the other host got %q", got)
	}
}

func TestAProviderFailureIsRetriedOnAReconnectAndARenewal(t *testing.T) {
	var sessionCalls atomic.Int32
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		if n == 1 {
			// Too long for the clock to end its renewal wait, which would otherwise race the close.
			hello(ctx, conn, 2*time.Hour)
			conn.Close(websocket.StatusGoingAway, "restart")
			return
		}
		hello(ctx, conn, 30*time.Minute)
		readOps(ctx, conn, make(chan map[string]any, 16))
	})
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		sessionCalls.Add(1)
		answer(201, fmt.Sprintf(`{"subprotocol":"traderspost.v1","session_id":"ses_1","expires_at":"2030-01-01T00:00:00Z","endpoints":{"trading":{"url":%q,"ticket":"t","expires_at":"2030-01-01T00:00:00Z"},"market":null}}`, wsURL(g)))(w, nil)
	}))
	t.Cleanup(api.Close)
	// The first connection works; the reconnect fails once, then works; the renewal fails once, then works.
	var calls atomic.Int32
	client, err := NewClient(WithBaseURL(api.URL), WithTokenProvider(func(context.Context) (string, error) {
		if n := calls.Add(1); n == 2 || n == 4 {
			return "", errors.New("not now")
		}
		return "token", nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	stream := NewStream(client.Streaming, TradingStream, append(quiet(&instantClock{from: time.Now(), renewals: 2}), noJitter)...)
	if _, err := collect(t, stream, isType("reauthorized")); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 5 || sessionCalls.Load() != 3 {
		t.Fatalf("want 5 calls of the provider and 3 sessions, got %d and %d", calls.Load(), sessionCalls.Load())
	}
}

func TestAProviderFailureOnTheFirstConnectionEndsTheStream(t *testing.T) {
	refused := errors.New("signed out")
	client, err := NewClient(WithBaseURL("http://127.0.0.1:1"), WithTokenProvider(func(context.Context) (string, error) { return "", refused }))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := collect(t, NewStream(client.Streaming, TradingStream, newQuiet()...), isType("hello")); !errors.Is(err, refused) {
		t.Fatalf("want the provider's error, got %v", err)
	}
}

func TestABodyThatSaysTheOutcomeIsUnknownIsBelievedOnAnyStatusButNeverForAPreview(t *testing.T) {
	for _, status := range []int{422, 409, 429, 500} {
		body := problem(status, "order_modify_failed", `,"outcome_unknown":true`)
		client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(status, body), answer(status, body)})
		_, err := client.Orders.Cancel(context.Background(), "account", "order", nil)
		var apiErr *Error
		if !errors.As(err, &apiErr) || !apiErr.OutcomeUnknown() || apiErr.Retryable() {
			t.Errorf("%d write: want an unknown outcome that is not retryable, got %v", status, err)
		}
		_, err = client.Orders.PreviewCancel(context.Background(), "account", "order", nil)
		if !errors.As(err, &apiErr) || apiErr.OutcomeUnknown() {
			t.Errorf("%d preview: want a known outcome, got %v", status, err)
		}
	}
}

func refusing(refuse ...string) func(int, *websocket.Conn, context.Context) {
	return func(_ int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var command map[string]any
			_ = json.Unmarshal(data, &command)
			if command["op"] != "subscribe" {
				continue
			}
			id, _ := command["id"].(string)
			if strings.Contains(strings.Join(refuse, ","), id) {
				send(ctx, conn, map[string]any{"type": "error", "id": id, "code": "invalid_symbols", "message": "None of the symbols is valid.", "ts": "2026-12-19T15:00:00Z"})
				continue
			}
			send(ctx, conn, map[string]any{"type": "subscribed", "id": id, "subscription_id": "sub_" + id, "ts": "2026-12-19T15:00:00Z"})
			send(ctx, conn, map[string]any{"type": "pong", "id": "after", "ts": "2026-12-19T15:00:00Z"})
		}
	}
}

func TestARefusedSubscriptionWithNoOtherEndsTheStream(t *testing.T) {
	for name, ids := range map[string][]string{"alone": {"bad"}, "all of two": {"bad", "worse"}} {
		g := newGateway(t, refusing(ids...))
		options := newQuiet()
		for _, id := range ids {
			options = append(options, WithStreamSubscription(StreamSubscription{ID: id, Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"$$$"}}))
		}
		seen, err := collect(t, NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, options...), isType("pong"))
		var refused *StreamSubscriptionRefusedError
		if !errors.As(err, &refused) || !errors.Is(err, ErrStreamSubscriptionRefused) || refused.SubscriptionID != ids[len(ids)-1] || refused.Code != "invalid_symbols" || g.conns.Load() != 1 {
			t.Fatalf("%s: want the refusal to end the stream, got %v", name, err)
		}
		if seen[len(seen)-1].StreamType() != "error" {
			t.Fatalf("%s: want the error message first", name)
		}
	}
}

func TestARefusedSubscriptionBesideALiveOneIsAMessage(t *testing.T) {
	for _, order := range [][]string{{"good", "bad"}, {"bad", "good"}} {
		g := newGateway(t, refusing("bad"))
		options := newQuiet()
		for _, id := range order {
			options = append(options, WithStreamSubscription(StreamSubscription{ID: id, Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"AAPL"}}))
		}
		seenError, seenPong := false, false
		_, err := collect(t, NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, options...), func(m StreamMessage) bool {
			seenError = seenError || m.StreamType() == "error"
			seenPong = seenPong || m.StreamType() == "pong"
			return seenError && seenPong
		})
		if err != nil {
			t.Fatalf("%v: %v", order, err)
		}
	}
}

func TestTheOAuthHelpersTakeTheCABundleOfTheClient(t *testing.T) {
	caFile, certificate := throwawayCA(t)
	server := httptest.NewUnstartedServer(http.HandlerFunc(answer(200, `{"access_token":"a","token_type":"Bearer","expires_in":60}`)))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{certificate}}
	server.StartTLS()
	t.Cleanup(server.Close)
	for _, httpClient := range []*http.Client{nil, {}} {
		oauth, err := NewOAuth(OAuthConfig{BaseURL: server.URL, ClientID: "app", CABundle: caFile, HTTPClient: httpClient})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := oauth.Refresh(context.Background(), RefreshParams{RefreshToken: "r"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := NewOAuth(OAuthConfig{CABundle: "no-such-file"}); !errors.Is(err, ErrConfiguration) || !strings.Contains(err.Error(), "CABundle") {
		t.Fatalf("want a configuration error that names CABundle, got %v", err)
	}
}

func TestAFixedTokenDoesNotShowWhenAGroupOfTheClientIsPrinted(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(404, problem(404, "not_found", ""))}, WithToken("secret-token"))
	if printed := fmt.Sprintf("%+v %+v %+v", client, client.Account, client.Orders); strings.Contains(printed, "secret-token") {
		t.Fatalf("the token shows: %s", printed)
	}
	_, _ = client.Account.Get(context.Background())
	if got := recorder.seen()[0].Header.Get("Authorization"); got != "Bearer secret-token" {
		t.Fatalf("want the token on the request, got %q", got)
	}
}
