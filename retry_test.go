package traderspost

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sync/atomic"
	"testing"
	"time"
)

var uuid = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestAWriteGetsARandomIdempotencyKeyAndARetryKeepsIt(t *testing.T) {
	flaky := answer(503, problem(503, "service_unavailable", ""), "Content-Type", "application/problem+json", "Retry-After", "0")
	ok := answer(200, `{"id":"8f0c2b6e-4a1d-4f7e-9c35-2d1e7a9b0c11","enabled":true,"changed":true}`)
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){flaky, flaky, wrapWritten(ok)})

	if _, err := client.Strategies.Enable(context.Background(), "strat-1", nil); err != nil {
		t.Fatal(err)
	}
	seen := recorder.seen()
	if len(seen) != 3 {
		t.Fatalf("want 3 attempts, got %d", len(seen))
	}
	key := seen[0].Header.Get("Idempotency-Key")
	if !uuid.MatchString(key) || seen[1].Header.Get("Idempotency-Key") != key || seen[2].Header.Get("Idempotency-Key") != key {
		t.Fatalf("want one UUID key on every attempt, got %q %q %q", key, seen[1].Header.Get("Idempotency-Key"), seen[2].Header.Get("Idempotency-Key"))
	}

	if _, err := client.Strategies.Enable(context.Background(), "strat-1", nil); err != nil {
		t.Fatal(err)
	}
	if recorder.seen()[3].Header.Get("Idempotency-Key") == key {
		t.Fatal("another call must get another key")
	}
}

// wrapWritten answers the body of a result as the written answer of a write.
func wrapWritten(_ func(http.ResponseWriter, *http.Request)) func(http.ResponseWriter, *http.Request) {
	return answer(200, `{"dry_run":false,"result":{"id":"8f0c2b6e-4a1d-4f7e-9c35-2d1e7a9b0c11","enabled":true,"changed":true},"preview":null}`)
}

func TestAnOrderIsRetriedAfterA429WithTheSameKey(t *testing.T) {
	limited := answer(429, problem(429, "rate_limited", ""), "Content-Type", "application/problem+json", "Retry-After", "0")
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){limited, answer(201, `{}`)})
	input := CreateOrderInput{Symbol: "AAPL", Side: OrderSideBuy, OrderType: OrderTypeValueMarket, Quantity: Ptr("10")}

	_, err := client.Orders.Create(context.Background(), "acc-1", input, nil)
	seen := recorder.seen()
	if err != nil || len(seen) != 2 || seen[0].Header.Get("Idempotency-Key") == "" || seen[0].Header.Get("Idempotency-Key") != seen[1].Header.Get("Idempotency-Key") {
		t.Fatalf("want a retry with the same key after the 429, got %v after %+v", err, seen)
	}
}

func TestAKeyOfTheCallWins(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){wrapWritten(nil)})

	if _, err := client.Strategies.Enable(context.Background(), "strat-1", &EnableStrategyParams{IdempotencyKey: Ptr("mine")}); err != nil {
		t.Fatal(err)
	}
	if got := recorder.seen()[0].Header.Get("Idempotency-Key"); got != "mine" {
		t.Fatalf("want the key of the call, got %q", got)
	}
}

func TestAReadIsRetriedOnA429AfterTheRetryAfterAndNotOnA404(t *testing.T) {
	limited := answer(429, problem(429, "rate_limited", ""), "Content-Type", "application/problem+json", "Retry-After", "1")
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){limited, answer(200, accountJSON)})

	started := time.Now()
	if _, err := client.Account.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed < time.Second || len(recorder.seen()) != 2 {
		t.Fatalf("want a retry after the Retry-After of 1s, got %d requests in %s", len(recorder.seen()), elapsed)
	}

	client, recorder = newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(404, problem(404, "not_found", ""), "Content-Type", "application/problem+json"), answer(200, accountJSON)})
	if _, err := client.Account.Get(context.Background()); !IsNotFound(err) || len(recorder.seen()) != 1 {
		t.Fatalf("a 404 must not be retried: %v, %d requests", err, len(recorder.seen()))
	}
}

func TestTheRetriesStopAtMaxRetriesAndTheLastAnswerIsTheError(t *testing.T) {
	down := answer(503, problem(503, "service_unavailable", ""), "Content-Type", "application/problem+json")
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){down}, WithMaxRetries(1))

	_, err := client.Account.Get(context.Background())
	if !IsServer(err) || len(recorder.seen()) != 2 {
		t.Fatalf("want a server error after 2 attempts, got %v after %d", err, len(recorder.seen()))
	}

	client, recorder = newTestClient(t, []func(http.ResponseWriter, *http.Request){down}, WithMaxRetries(0))
	if _, err := client.Account.Get(context.Background()); !IsServer(err) || len(recorder.seen()) != 1 {
		t.Fatalf("want no retry, got %d attempts", len(recorder.seen()))
	}
}

func TestARequestThatGotNoAnswerIsRetried(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			hijacker := w.(http.Hijacker)
			connection, _, _ := hijacker.Hijack()
			_ = connection.Close()
			return
		}
		answer(200, accountJSON)(w, r)
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL), withRetryDelay(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := client.Account.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatalf("want 2 attempts, got %d", calls.Load())
	}
}

func TestTheTimeoutEndsAnAttemptThatIsTooSlow(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL), WithTimeout(50*time.Millisecond), WithMaxRetries(0))
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Account.Get(context.Background())
	if !IsConnection(err) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want a connection error wrapping the deadline, got %v", err)
	}
}

func TestAContextThatEndsStopsTheWaitBetweenRetries(t *testing.T) {
	down := answer(503, problem(503, "service_unavailable", ""), "Content-Type", "application/problem+json", "Retry-After", "30")
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){down})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	started := time.Now()
	_, err := client.Account.Get(ctx)
	if !IsConnection(err) || time.Since(started) > 5*time.Second {
		t.Fatalf("want a prompt connection error, got %v after %s", err, time.Since(started))
	}
}

func TestTheInjectedHTTPClientIsUsedAndKeepsItsOwnSettings(t *testing.T) {
	var used atomic.Bool
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		used.Store(true)
		recorder := httptest.NewRecorder()
		answer(200, accountJSON)(recorder, r)
		return recorder.Result(), nil
	})
	injected := &http.Client{Transport: transport, Timeout: time.Minute}
	client, err := NewClient(WithToken("t"), WithHTTPClient(injected), WithMaxRetries(0))
	if err != nil {
		t.Fatal(err)
	}

	account, err := client.Account.Get(context.Background())
	if err != nil || account.Name != "Wage Capital" || !used.Load() {
		t.Fatalf("the injected transport was not used: %v", err)
	}
	if _, wrapped := injected.Transport.(*retryTransport); wrapped {
		t.Fatal("the client given must not be changed")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestAWriteIsNeverRetriedAfterAnAnswerThatMayHaveBeenActedOn(t *testing.T) {
	problemJSON := "Content-Type"
	cases := map[string]func(http.ResponseWriter, *http.Request){
		"502":                     answer(502, problem(502, "bad_gateway", ""), problemJSON, "application/problem+json", "Retry-After", "0"),
		"503 without Retry-After": answer(503, problem(503, "service_unavailable", ""), problemJSON, "application/problem+json"),
		"504":                     answer(504, problem(504, "gateway_timeout", ""), problemJSON, "application/problem+json", "Retry-After", "0"),
		"503 outcome unknown":     answer(503, problem(503, "unknown", `,"outcome_unknown":true`), problemJSON, "application/problem+json", "Retry-After", "0"),
		"503 with the key kept":   answer(503, problem(503, "kept", ""), problemJSON, "application/problem+json", "Retry-After", "0", "Idempotency-Key-Kept", "true"),
	}
	for name, handler := range cases {
		client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){handler, wrapWritten(nil)})

		_, err := client.Strategies.Enable(context.Background(), "strat-1", nil)
		if !IsServer(err) || len(recorder.seen()) != 1 {
			t.Errorf("%s: want one attempt and a server error, got %v after %d", name, err, len(recorder.seen()))
		}
	}
}

func TestAWriteIsNotRetriedAfterATimeoutWaitingForTheAnswer(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL), WithTimeout(50*time.Millisecond), withRetryDelay(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Strategies.Enable(context.Background(), "strat-1", nil)
	if !IsConnection(err) || calls.Load() != 1 {
		t.Fatalf("want one attempt and a connection error, got %v after %d", err, calls.Load())
	}
}

func TestAWriteIsRetriedAfterAFailureBeforeTheRequestWasSent(t *testing.T) {
	var attempts atomic.Int32
	refused := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		attempts.Add(1)
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	})}
	client, err := NewClient(WithToken("t"), WithBaseURL("http://127.0.0.1:1"), WithHTTPClient(refused), withRetryDelay(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Strategies.Enable(context.Background(), "strat-1", nil)
	if !IsConnection(err) || attempts.Load() != 3 {
		t.Fatalf("want 3 attempts after a refused connection, got %v after %d", err, attempts.Load())
	}
}

func TestAReadIsRetriedAfterA502AndA503WithoutRetryAfter(t *testing.T) {
	for _, status := range []int{502, 503, 504} {
		down := answer(status, problem(status, "down", ""), "Content-Type", "application/problem+json")
		client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){down, answer(200, accountJSON)})

		if _, err := client.Account.Get(context.Background()); err != nil || len(recorder.seen()) != 2 {
			t.Errorf("%d: want a retry and a success, got %v after %d", status, err, len(recorder.seen()))
		}
	}
}

func TestAWriteTheAPINeverRepeatsIsNotRetriedAfterA503(t *testing.T) {
	down := answer(503, problem(503, "down", ""), "Content-Type", "application/problem+json", "Retry-After", "0")
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){down, answer(200, `{}`)})

	_, err := client.Positions.Close(context.Background(), "acc-1", "AAPL", nil)
	if !IsServer(err) || len(recorder.seen()) != 1 {
		t.Fatalf("a close must not be retried after a 503: %v after %d", err, len(recorder.seen()))
	}
}
