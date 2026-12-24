package traderspost

import (
	"context"
	"errors"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func closeAll(ctx context.Context, client *Client, opts ...CallOption) error {
	_, err := client.Positions.CloseAll(ctx, "account-1", nil, opts...)
	return err
}

func TestAWriteWhoseKeyWasKeptIsUnknownAndNotRetryableOnAnyStatus(t *testing.T) {
	for _, status := range []int{400, 409, 422, 429, 500, 503} {
		client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(status, problem(status, "kept", ""), "Idempotency-Key-Kept", "true", "Retry-After", "1")})
		_, err := client.Strategies.Delete(context.Background(), "strategy-1", nil)
		if !IsOutcomeUnknown(err) || IsRetryable(err) {
			t.Fatalf("%d: unknown=%t retryable=%t %v", status, IsOutcomeUnknown(err), IsRetryable(err), err)
		}
	}
}

func TestARedirectIsNeverFollowed(t *testing.T) {
	for _, status := range []int{301, 302, 303, 307, 308} {
		client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(status, "", "Location", "/elsewhere"), answer(200, accountJSON)}, WithHTTPClient(&http.Client{}))
		_, err := client.Account.Get(context.Background())
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.StatusCode != status || len(recorder.seen()) != 1 {
			t.Fatalf("%d: %v after %d requests", status, err, len(recorder.seen()))
		}
	}
}

func TestAnIdThatWouldCallAnotherRouteIsRefusedBeforeAnythingIsSent(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)})
	ctx := context.Background()
	for _, id := range []string{"", ".", ".."} {
		calls := map[string]error{}
		_, calls["get"] = client.Strategies.Get(ctx, id)
		_, calls["delete"] = client.Strategies.Delete(ctx, id, nil)
		_, calls["preview"] = client.Strategies.PreviewDelete(ctx, id, nil)
		_, calls["second id"] = client.Orders.Cancel(ctx, "account-1", id, nil)
		for _, err := range client.Orders.ListAll(ctx, id, nil) {
			calls["walk"] = err
		}
		for name, err := range calls {
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("%s %q: %v", name, id, err)
			}
		}
	}
	if sent := len(recorder.seen()); sent != 0 {
		t.Fatalf("%d requests were sent", sent)
	}
}

func TestASuccessThatIsNotJSONIsTheClientsErrorAndAWriteIsUnknown(t *testing.T) {
	for _, body := range []struct{ body, contentType string }{{"<html>portal</html>", "text/html"}, {"<html>portal</html>", "application/json"}, {"", "application/json"}, {"null", "application/json"}} {
		reply := answer(200, body.body, "Content-Type", body.contentType)
		client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){reply})
		ctx := context.Background()
		_, read := client.Account.Get(ctx)
		if !errors.Is(read, ErrDecode) || IsOutcomeUnknown(read) {
			t.Fatalf("read %q as %s: %v", body.body, body.contentType, read)
		}
		_, write := client.Strategies.Delete(ctx, "strategy-1", nil)
		if !errors.Is(write, ErrDecode) || !IsOutcomeUnknown(write) || IsRetryable(write) {
			t.Fatalf("write %q as %s: %v", body.body, body.contentType, write)
		}
		if order := closeAll(ctx, client); !errors.Is(order, ErrDecode) || !IsOutcomeUnknown(order) {
			t.Fatalf("order write %q as %s: %v", body.body, body.contentType, order)
		}
	}
}

func TestAnEmptyIdempotencyKeyIsReplacedByARandomOne(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(500, problem(500, "error", ""))})
	ctx := context.Background()
	for _, key := range []string{"", "  "} {
		_ = closeAll(ctx, client, WithIdempotencyKey(key))
		_, _ = client.Strategies.Delete(ctx, "strategy-1", &DeleteStrategyParams{IdempotencyKey: Ptr(key)})
	}
	for _, request := range recorder.seen() {
		if sent := request.Header.Get("Idempotency-Key"); len(sent) != 36 {
			t.Fatalf("want a UUID, got %q", sent)
		}
	}
}

func TestAHugeTimeoutDoesNotBecomeAnImmediateOne(t *testing.T) {
	huge := time.Duration(math.MaxInt64)
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)}, WithTimeout(huge))
	for _, options := range [][]CallOption{nil, {WithTimeout(huge)}} {
		if _, err := client.Account.Get(context.Background(), options...); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAnIdleCloseReconnectsWhileSomethingIsSubscribed(t *testing.T) {
	ops := make(chan map[string]any, 8)
	g := newGateway(t, func(n int, conn *websocket.Conn, ctx context.Context) {
		hello(ctx, conn, time.Hour)
		if n == 1 {
			_, _, _ = conn.Read(ctx)
			conn.Close(closeIdle, "idle")
			return
		}
		readOps(ctx, conn, ops)
	})
	stream := NewStream(&fakeSessions{url: wsURL(g)}, MarketStream, append(newQuiet(), noJitter, WithStreamSubscription(QuoteSubscription("AAPL")))...)
	_, err := collect(t, stream, func(m StreamMessage) bool { return m.StreamType() == "subscribed" })
	if err != nil {
		t.Fatal(err)
	}
	if op := <-ops; op["op"] != "subscribe" {
		t.Fatalf("want the subscription sent again, got %v", op)
	}
}

// A RoundTripper of the caller may retry: the first attempt reaches the server, the answer is lost and the next one cannot connect. What
// comes back names the last attempt only, so the write is never said to be not sent.
func TestAWriteOfARetryingRoundTripperIsNeverSaidToBeNotSent(t *testing.T) {
	var reached atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		reached.Add(1)
		panic(http.ErrAbortHandler)
	}))
	defer server.Close()
	retrying := roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if response, err := http.DefaultTransport.RoundTrip(request); err == nil {
			return response, nil
		}
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	})
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL), WithHTTPClient(&http.Client{Transport: retrying}))
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Strategies.Delete(context.Background(), "strategy-1", nil)

	var apiErr *Error
	if reached.Load() == 0 || !errors.As(err, &apiErr) || !apiErr.OutcomeUnknown() || apiErr.Retryable() || apiErr.IdempotencyKey == "" {
		t.Fatalf("want an unknown outcome with its key after %d requests reached the server, got %v", reached.Load(), err)
	}
}
