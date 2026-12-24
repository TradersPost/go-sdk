package traderspost

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
)

func TestAHeaderThatCannotBeSentIsRefusedBeforeAnythingIsSent(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, `{}`)})
	for _, headers := range []http.Header{{"X Trace": {"a"}}, {"X-Trace": {"café"}}, {"": {"a"}}, {"X-Trace:": {"a"}}, {"X-Tré": {"a"}}, {"X-Trace": {"a\r\nb"}}} {
		_, err := client.Strategies.Delete(context.Background(), "9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26", nil, WithHeaders(headers))
		if !errors.Is(err, ErrInvalidArgument) || IsOutcomeUnknown(err) {
			t.Fatalf("%q: want an invalid argument, got %v", headers, err)
		}
	}
	if sent := len(recorder.requests); sent != 0 {
		t.Fatalf("%d requests were sent", sent)
	}
}

func TestAnAnswerThatNamesIdentityBesideGzipIsRead(t *testing.T) {
	gzipped := func(body string) string {
		var b bytes.Buffer
		w := gzip.NewWriter(&b)
		_, _ = w.Write([]byte(body))
		_ = w.Close()
		return b.String()
	}
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){
		answer(200, gzipped(accountJSON), "Content-Encoding", "identity, gzip"),
		answer(422, gzipped(problem(422, "validation_failed", `,"outcome_unknown":true`)), "Content-Type", "application/problem+json", "Content-Encoding", "identity, gzip"),
	})
	account, err := client.Account.Get(context.Background())
	if err != nil || account.Name != "Wage Capital" {
		t.Fatalf("want the account, got %v %v", account, err)
	}
	_, err = client.Strategies.Delete(context.Background(), "9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26", nil)
	if !IsOutcomeUnknown(err) {
		t.Fatalf("want the outcome unknown as the problem says, got %v", err)
	}
}

func TestABaseURLOfTheOAuthHelpersWithAQueryOrAFragmentIsRefused(t *testing.T) {
	for _, bad := range []string{"https://host.test?x=1", "https://host.test/p?", "https://host.test#f"} {
		if _, err := NewOAuth(OAuthConfig{BaseURL: bad, ClientID: "app"}); !errors.Is(err, ErrConfiguration) {
			t.Fatalf("%s: want a configuration error, got %v", bad, err)
		}
	}
}

func TestAGoodbyeThatAsksForYearsIsWaitedForAtMostAnHour(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		if n == 1 {
			send(ctx, conn, map[string]any{"type": "goodbye", "ts": "2026-12-19T15:00:00Z", "reason": "going_away", "reconnect_after_ms": int64(315360000000)})
			conn.Close(websocket.StatusCode(4503), "restart")
			return
		}
		<-ctx.Done()
	})
	seen, err := collect(t, NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, newQuiet()...), isType("reconnecting"))
	if err != nil {
		t.Fatal(err)
	}
	if wait := seen[len(seen)-1].(*ReconnectingMessage).Wait; wait != time.Hour {
		t.Fatalf("want an hour, got %v", wait)
	}
}

func TestAPingIntervalOrSilenceLimitThatIsNotPositiveIsRefused(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		<-ctx.Done()
	})
	for _, timings := range [][2]time.Duration{{0, time.Hour}, {time.Hour, 0}, {-time.Second, time.Hour}} {
		stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, WithStreamTimings(timings[0], timings[1], time.Minute))
		if _, err := collect(t, stream, isType("hello")); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("%v: want an invalid argument, got %v", timings, err)
		}
	}
}

func TestARefusalOfASubscriptionThatWasWithdrawnDoesNotEndTheStream(t *testing.T) {
	withdrawn := make(chan struct{})
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		_, data, err := conn.Read(ctx)
		if err != nil || !bytes.Contains(data, []byte(`"subscribe"`)) {
			return
		}
		send(ctx, conn, map[string]any{"type": "pong", "id": "read", "ts": "2026-12-19T15:00:00Z"})
		<-withdrawn
		send(ctx, conn, map[string]any{"type": "error", "id": "bad", "code": "invalid_symbols", "message": "no", "ts": "2026-12-19T15:00:00Z"})
		send(ctx, conn, map[string]any{"type": "pong", "id": "after", "ts": "2026-12-19T15:00:00Z"})
		<-ctx.Done()
	})
	options := append(newQuiet(), WithStreamSubscription(StreamSubscription{ID: "bad", Channels: []StreamChannel{StreamChannelQuotes}, Symbols: []string{"$$$"}}))
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, options...)
	pongs := 0
	if _, err := collect(t, stream, func(m StreamMessage) bool {
		if m.StreamType() == "pong" {
			if pongs++; pongs == 1 {
				stream.Unsubscribe("bad")
				close(withdrawn)
			}
		}
		return pongs == 2
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAWriteWhoseContextHasAlreadyEndedSaysNothingWasSent(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, `{}`)})
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, stop := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer stop()
	for ctx, want := range map[context.Context]error{cancelled: context.Canceled, expired: context.DeadlineExceeded} {
		_, err := client.Orders.Create(ctx, "acc-1", CreateOrderInput{Symbol: "AAPL", Side: OrderSideBuy}, nil)
		if !errors.Is(err, want) || IsOutcomeUnknown(err) {
			t.Fatalf("want %v with nothing sent, got unknown %v: %v", want, IsOutcomeUnknown(err), err)
		}
	}
	if sent := len(recorder.requests); sent != 0 {
		t.Fatalf("%d requests were sent", sent)
	}
}

func TestABaseURLOrGatewayThatCannotBeUsedIsRefused(t *testing.T) {
	for _, bad := range []string{"https://host.test?a=1", "https://host.test?", "https://host.test#frag", "https://user:s3cret@host.test"} {
		_, err := NewClient(WithToken("t"), WithBaseURL(bad))
		if !errors.Is(err, ErrConfiguration) || strings.Contains(err.Error(), "s3cret") {
			t.Errorf("%s: want a configuration error that does not repeat it, got %v", bad, err)
		}
	}
	for _, bad := range []string{"wss://:8443", "wss://host.test?"} {
		stream := NewStream(&fakeSessions{url: "ws://127.0.0.1:1", err: errors.New("no session")}, MarketStream, WithStreamGatewayURL(bad))
		if !stream.badURL {
			t.Errorf("%s: want the gateway refused", bad)
		}
	}
}

func TestAnOAuthTransportErrorNamesItsCauseOnce(t *testing.T) {
	failing := roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, errors.New("boom") })
	oauth, err := NewOAuth(OAuthConfig{ClientID: "app", HTTPClient: &http.Client{Transport: failing}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = oauth.Discover(context.Background()); err == nil || strings.Count(err.Error(), "*errors.errorString") != 1 {
		t.Fatalf("want the cause once, got %v", err)
	}
}

// slowSessions answers the first Open when it is released.
type slowSessions struct {
	StreamingAPI
	asked   chan struct{}
	release chan struct{}
}

func (s *slowSessions) Open(context.Context, *CreateStreamingSessionInput, ...CallOption) (*StreamingSession, error) {
	select {
	case s.asked <- struct{}{}:
	default:
	}
	<-s.release
	return nil, errors.New("no session")
}

func TestAStreamWaitingForTheOtherEndpointsSessionCanStillBeCancelled(t *testing.T) {
	slow := &slowSessions{asked: make(chan struct{}, 1), release: make(chan struct{})}
	shared := &sharedStreaming{StreamingAPI: slow}
	var running sync.WaitGroup
	defer running.Wait()
	defer close(slow.release)
	read := func(ctx context.Context, endpoint StreamEndpoint) <-chan struct{} {
		done := make(chan struct{})
		running.Add(1)
		go func() {
			defer running.Done()
			defer close(done)
			for range NewStream(shared, endpoint).Messages(ctx) {
			}
		}()
		return done
	}
	market, stopMarket := context.WithCancel(context.Background())
	defer stopMarket()
	read(market, MarketStream)
	<-slow.asked
	trading, stopTrading := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer stopTrading()
	select {
	case <-read(trading, TradingStream):
	case <-time.After(2 * time.Second):
		t.Fatal("the second stream waited for the first one's session request")
	}
}

func TestASilentOrRefusedConnectionIsDroppedWithoutWaitingForACloseFrame(t *testing.T) {
	stop := make(chan struct{})
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		<-stop // never reads, so it never answers a close frame
	})
	defer close(stop)
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, WithStreamTimings(time.Hour, 100*time.Millisecond, time.Minute))
	started := time.Now()
	seen, err := collect(t, stream, isType("reconnecting"))
	if err != nil {
		t.Fatal(err)
	}
	if took, last := time.Since(started), seen[len(seen)-1].(*ReconnectingMessage); took > 3*time.Second || last.Reason != StreamReasonSilent {
		t.Fatalf("want a silent reconnect at once, got %v after %v", last.Reason, took)
	}
}

func TestTheTimeAConsumerTakesIsNotSilenceOfTheSocket(t *testing.T) {
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		for i := range 40 {
			send(ctx, conn, map[string]any{"type": "pong", "id": "p" + strconv.Itoa(i), "ts": "2026-12-19T15:00:00Z"})
		}
		<-ctx.Done()
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, WithStreamQueueSize(1), WithStreamTimings(time.Hour, 80*time.Millisecond, time.Minute))
	pongs := 0
	seen, err := collect(t, stream, func(m StreamMessage) bool {
		if m.StreamType() == "pong" {
			if pongs++; pongs%10 == 1 {
				time.Sleep(150 * time.Millisecond) // the consumer is behind
			}
		}
		return pongs == 40 || m.StreamType() == "reconnecting"
	})
	if err != nil {
		t.Fatal(err)
	}
	if pongs != 40 {
		t.Fatalf("the stream reconnected after %d messages: %+v", pongs, seen[len(seen)-1])
	}
}

func TestAQuotesSubscriptionWithoutSymbolsIsRefusedWhenItIsMade(t *testing.T) {
	sessions := &fakeSessions{url: "ws://127.0.0.1:1"}
	stream := NewStream(sessions, MarketStream, append(newQuiet(), WithStreamSubscription(QuoteSubscription()))...)
	seen, err := collect(t, stream, func(StreamMessage) bool { return false })
	if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "symbols") {
		t.Fatalf("want the subscription refused, got %v after %v", err, seen)
	}
	if sessions.opens.Load() != 0 {
		t.Fatalf("no session may be asked for, got %+v", seen)
	}

	later := NewStream(sessions, MarketStream)
	if id := later.Subscribe(QuoteSubscription()); id != "" || len(later.subs) != 0 {
		t.Fatalf("want nothing added, got %q", id)
	}
	if id := later.Subscribe(StreamSubscription{Channels: []StreamChannel{StreamChannelQuotes}, Sources: []string{"massive"}}); id != "" {
		t.Fatalf("sources do not stand in for symbols, got %q", id)
	}
}

func TestAWithdrawnSubscriptionIsNotKeptAndOneWithdrawnBeforeItsAnswerIsStillUnsubscribed(t *testing.T) {
	withdrawn := make(chan struct{})
	var once sync.Once
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		ops := make(chan map[string]any, 16)
		go func() { // not readOps, which answers a subscribe itself
			for {
				_, data, err := conn.Read(ctx)
				if err != nil {
					return
				}
				var op map[string]any
				if json.Unmarshal(data, &op) == nil && op["op"] != "ping" {
					ops <- op
				}
			}
		}()
		early, later := <-ops, <-ops
		send(ctx, conn, map[string]any{"type": "subscribed", "id": later["id"], "subscription_id": "sub_later", "ts": "2026-12-20T12:00:00Z"})
		select {
		case <-withdrawn:
		case <-ctx.Done():
			return
		}
		<-ops // the unsubscribe of "later"
		send(ctx, conn, map[string]any{"type": "subscribed", "id": early["id"], "subscription_id": "sub_early", "ts": "2026-12-20T12:00:00Z"})
		<-ops // the unsubscribe of "early", which was withdrawn before the gateway answered it
		send(ctx, conn, map[string]any{"type": "pong", "id": "done", "ts": "2026-12-20T12:00:00Z"})
		<-ctx.Done()
	})
	early, later := QuoteSubscription("AAPL"), QuoteSubscription("MSFT")
	early.ID, later.ID = "early", "later"
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, append(newQuiet(), WithStreamSubscription(early), WithStreamSubscription(later))...)
	_, err := collect(t, stream, func(m StreamMessage) bool {
		if m.StreamType() == "subscribed" && m.(*SubscribedMessage).ID == "later" {
			stream.Unsubscribe("early")
			stream.Unsubscribe("later")
			once.Do(func() { close(withdrawn) })
		}
		return m.StreamType() == "pong" || m.StreamType() == "reconnecting"
	})
	if err != nil {
		t.Fatal(err)
	}
	stream.mu.Lock()
	defer stream.mu.Unlock()
	if len(stream.subs) != 0 {
		t.Fatalf("%d withdrawn subscriptions are still kept", len(stream.subs))
	}
}

func TestAMissingTokenIsSaidOnce(t *testing.T) {
	_, err := NewClient(WithToken("  "))
	if !errors.Is(err, ErrMissingToken) || strings.Count(err.Error(), "no API token") != 1 || strings.Count(err.Error(), "traderspost:") != 1 {
		t.Fatalf("want the message once, got %v", err)
	}
}

func TestAReadOfTheTokenProviderDoesNotCarryTheOptionsOfTheCallItIsFor(t *testing.T) {
	recorder := &recorder{script: []func(http.ResponseWriter, *http.Request){
		answer(200, accountJSON, "X-Request-Id", "inner"), answer(404, problem(404, "not_found", ""), "X-Request-Id", "outer"),
	}}
	server := httptest.NewServer(recorder)
	t.Cleanup(server.Close)
	other, err := NewClient(WithToken("t"), WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	var inner error
	client, err := NewClient(WithBaseURL(server.URL), WithTokenProvider(func(ctx context.Context) (string, error) {
		_, inner = other.Account.Get(ctx)
		return "provided", nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	var seen []string
	var captured ResponseInfo
	_, err = client.Strategies.Delete(CaptureResponse(context.Background(), &captured), "9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26", nil,
		WithIdempotencyKey("outer-key"), WithHeaders(http.Header{"X-Trace": {"outer"}}), WithOnResponse(func(r ResponseInfo) { seen = append(seen, r.RequestID) }))
	if inner != nil || !errors.Is(err, ErrNotFound) {
		t.Fatalf("inner: %v, outer: %v", inner, err)
	}
	sent := recorder.seen()
	if sent[0].Header.Get("Idempotency-Key") != "" || sent[0].Header.Get("X-Trace") != "" || sent[1].Header.Get("Idempotency-Key") != "outer-key" {
		t.Fatalf("the read of the provider took the options of the call: %v", sent[0].Header)
	}
	if len(seen) != 1 || seen[0] != "outer" || captured.RequestID != "outer" {
		t.Fatalf("want only the answer of the call, got %v and %q", seen, captured.RequestID)
	}
}

// memoryConn is a socket in memory, for a test on the fake time of synctest: Read hands out what the test sends.
type memoryConn struct{ frames chan []byte }

func (c memoryConn) Read(ctx context.Context) (websocket.MessageType, []byte, error) {
	select {
	case data := <-c.frames:
		return websocket.MessageText, data, nil
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
}

func (memoryConn) Write(context.Context, websocket.MessageType, []byte) error { return nil }
func (memoryConn) CloseNow() error                                            { return nil }

func TestTheTimeAConsumerTakesWhileTheStreamConnectsIsNotSilence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := memoryConn{frames: make(chan []byte, 2)}
		conn.frames <- []byte(`{"type":"hello","ts":"2026-12-19T15:00:00Z","session_id":"ses_1","expires_at":"2030-01-01T00:00:00Z","accounts":[]}`)
		time.AfterFunc(700*time.Millisecond, func() { conn.frames <- []byte(`{"type":"pong","id":"p","ts":"2026-12-19T15:00:00Z"}`) })
		dial := func(context.Context, string, *websocket.DialOptions) (StreamConn, *http.Response, error) {
			return conn, nil, nil
		}
		stream := NewStream(&fakeSessions{url: "ws://gateway.test"}, MarketStream, WithStreamDialer(dial), WithStreamQueueSize(1), WithStreamTimings(time.Hour, 400*time.Millisecond, time.Minute))
		for message, err := range stream.Messages(context.Background()) {
			if err != nil {
				t.Fatal(err)
			}
			if message.StreamType() == "connecting" {
				time.Sleep(600 * time.Millisecond) // the consumer is behind while the stream connects
			}
			if reconnecting, ok := message.(*ReconnectingMessage); ok {
				t.Fatalf("a healthy stream reconnected: %s", reconnecting.Reason)
			}
			if message.StreamType() == "pong" {
				break
			}
		}
	})
}

func TestAnEmptyListOfASubscriptionIsSentSoThatItIsNeverReadAsAll(t *testing.T) {
	command := StreamSubscription{Channels: []StreamChannel{StreamChannelOrders}, Symbols: []string{}, Accounts: []StreamAccountSelector{}, Sources: []string{}, AssetClasses: []AssetClass{}, Events: []string{}}.command("s1")
	encoded, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{`"symbols":[]`, `"accounts":[]`, `"sources":[]`, `"asset_classes":[]`, `"events":[]`} {
		if !strings.Contains(string(encoded), field) {
			t.Errorf("want %s in %s", field, encoded)
		}
	}
	if unset := TradingSubscription().command("s2"); len(unset) != 3 {
		t.Fatalf("a list that was not set is left out, got %v", unset)
	}
}

func TestARepeatedKeyOfARotationSaysTheSecretIsNotReplayedAndTheRotationWasApplied(t *testing.T) {
	replay := `{"dry_run":false,"result":{"applied":true,"replayed":true,"message":"This change was already applied."},"preview":null}`
	first := `{"dry_run":false,"result":{"webhook_id":"9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26","url":"https://webhooks.example/trading/webhook/a/b"},"preview":null}`
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, first), answer(200, replay, "X-Request-Id", "req_2", "Idempotent-Replayed", "true")})
	id := "9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26"
	rotated, err := client.Strategies.RotateWebhook(context.Background(), id, nil, WithIdempotencyKey("k-1"))
	if err != nil || rotated.Url == "" {
		t.Fatalf("the first answer has the address: %v %v", rotated, err)
	}
	rotated, err = client.Strategies.RotateWebhook(context.Background(), id, nil, WithIdempotencyKey("k-1"))
	var apiErr *Error
	if rotated != nil || !errors.As(err, &apiErr) {
		t.Fatalf("want an error, got %v %v", rotated, err)
	}
	if apiErr.Code != "secret_not_replayed" || apiErr.StatusCode != 200 || apiErr.RequestID != "req_2" || apiErr.IdempotencyKey != "k-1" || apiErr.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("got %+v", apiErr)
	}
	if apiErr.Retryable() || apiErr.OutcomeUnknown() || !strings.Contains(apiErr.Message, "GetWebhook") {
		t.Fatalf("it was applied and is not to be repeated: %v", apiErr)
	}
}
