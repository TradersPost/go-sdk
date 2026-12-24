package traderspost

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var uuid = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// wrapWritten answers the body of a result as the written answer of a write.
func wrapWritten(_ func(http.ResponseWriter, *http.Request)) func(http.ResponseWriter, *http.Request) {
	return answer(200, `{"dry_run":false,"result":{"id":"8f0c2b6e-4a1d-4f7e-9c35-2d1e7a9b0c11","enabled":true,"changed":true},"preview":null}`)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestAWriteGetsARandomIdempotencyKeyPerCallAndTheErrorSaysWhich(t *testing.T) {
	down := answer(503, problem(503, "service_unavailable", ""), "Content-Type", "application/problem+json", "Retry-After", "0")
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){down, down})

	_, first := client.Strategies.Enable(context.Background(), "strat-1", nil)
	_, second := client.Strategies.Enable(context.Background(), "strat-1", nil)
	seen := recorder.seen()
	if len(seen) != 2 {
		t.Fatalf("the client never repeats a call: want 2 requests for 2 calls, got %d", len(seen))
	}
	key := seen[0].Header.Get("Idempotency-Key")
	var one, two *Error
	if !errors.As(first, &one) || !errors.As(second, &two) {
		t.Fatal(first, second)
	}
	if !uuid.MatchString(key) || one.IdempotencyKey != key || two.IdempotencyKey != seen[1].Header.Get("Idempotency-Key") || two.IdempotencyKey == key {
		t.Fatalf("want a UUID per call, the same in the error: %q %q %q", key, one.IdempotencyKey, two.IdempotencyKey)
	}
}

func TestAKeyOfTheCallWinsAndANewCallWithItIsTheSameRequest(t *testing.T) {
	down := answer(504, problem(504, "gateway_timeout", ""), "Content-Type", "application/problem+json")
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){down, wrapWritten(nil)})
	params := &EnableStrategyParams{IdempotencyKey: Ptr("mine")}

	_, err := client.Strategies.Enable(context.Background(), "strat-1", params)
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.IdempotencyKey != "mine" || apiErr.Retryable() {
		t.Fatalf("want the key of the call in the error of a 504, not retryable: %+v", err)
	}
	if _, err := client.Strategies.Enable(context.Background(), "strat-1", &EnableStrategyParams{IdempotencyKey: &apiErr.IdempotencyKey}); err != nil {
		t.Fatal(err)
	}
	seen := recorder.seen()
	if len(seen) != 2 || seen[0].Header.Get("Idempotency-Key") != "mine" || seen[1].Header.Get("Idempotency-Key") != "mine" {
		t.Fatalf("want both requests with the key of the caller, got %+v", seen)
	}
}

func TestAReadHasNoKeyAndTheErrorKeepsTheStatusTheHeadersAndTheRawBody(t *testing.T) {
	body := problem(429, "rate_limited", "")
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(429, body, "Content-Type", "application/problem+json", "Retry-After", "7", "X-Custom", "yes")})

	_, err := client.Account.Get(context.Background())
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.IdempotencyKey != "" || recorder.seen()[0].Header.Get("Idempotency-Key") != "" {
		t.Fatalf("a read has no key: %+v", err)
	}
	if apiErr.StatusCode != 429 || apiErr.Header.Get("X-Custom") != "yes" || string(apiErr.Body) != body || apiErr.Problem == nil || apiErr.RetryAfter != 7*time.Second || len(recorder.seen()) != 1 {
		t.Fatalf("the error must keep everything and nothing is repeated: %+v after %d", apiErr, len(recorder.seen()))
	}
}

func TestACallThatGotNoAnswerIsNeverRepeated(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		connection, _, _ := w.(http.Hijacker).Hijack()
		_ = connection.Close()
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Strategies.Enable(context.Background(), "strat-1", nil)
	var apiErr *Error
	if !errors.As(err, &apiErr) || !IsConnection(err) || calls.Load() != 1 || apiErr.IdempotencyKey == "" || apiErr.Unwrap() == nil {
		t.Fatalf("want one request and a connection error with the key and the cause, got %v after %d", err, calls.Load())
	}
}

// fakeDeadlines stands in for the request timer: a deadline it makes ends (as context.DeadlineExceeded) when the server handler has
// received the request (fire), never by elapsed time, and it records the durations asked for.
type fakeDeadlines struct {
	mu    sync.Mutex
	asked []time.Duration
	fire  chan struct{}
}

func newFakeDeadlines() *fakeDeadlines { return &fakeDeadlines{fire: make(chan struct{}, 16)} }

func (f *fakeDeadlines) option() Option {
	return optionFunc(func(s *settings) { s.deadline = f.with })
}

func (f *fakeDeadlines) durations() []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Duration(nil), f.asked...)
}

func (f *fakeDeadlines) with(parent context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	f.mu.Lock()
	f.asked = append(f.asked, d)
	f.mu.Unlock()
	c := &firedContext{Context: parent, done: make(chan struct{})}
	go func() {
		select {
		case <-f.fire:
			c.finish(context.DeadlineExceeded)
		case <-parent.Done():
			c.finish(parent.Err())
		case <-c.done:
		}
	}()
	return c, func() { c.finish(context.Canceled) }
}

type firedContext struct {
	context.Context
	mu   sync.Mutex
	done chan struct{}
	err  error
}

func (c *firedContext) finish(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err == nil {
		c.err = err
		close(c.done)
	}
}

func (c *firedContext) Done() <-chan struct{} { return c.done }

func (c *firedContext) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func TestTheTimeoutEndsARequestThatIsTooSlow(t *testing.T) {
	deadlines := newFakeDeadlines()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		deadlines.fire <- struct{}{}
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL), WithTimeout(50*time.Millisecond), deadlines.option())
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Account.Get(context.Background())
	if !IsTimeout(err) || IsConnection(err) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want a timeout error wrapping the deadline, got %v", err)
	}
}

func TestTheInjectedHTTPClientIsUsedAndKeepsItsOwnSettings(t *testing.T) {
	var used atomic.Bool
	fake := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		used.Store(true)
		recorder := httptest.NewRecorder()
		answer(200, accountJSON)(recorder, r)
		return recorder.Result(), nil
	})
	injected := &http.Client{Transport: fake, Timeout: time.Minute}
	client, err := NewClient(WithToken("t"), WithHTTPClient(injected))
	if err != nil {
		t.Fatal(err)
	}

	account, err := client.Account.Get(context.Background())
	if err != nil || account.Name != "Wage Capital" || !used.Load() {
		t.Fatalf("the injected transport was not used: %v", err)
	}
	if _, wrapped := injected.Transport.(*transport); wrapped {
		t.Fatal("the client given must not be changed")
	}
}

// step is one scripted try of a call: the answer, or the failure of the transport.
type step struct {
	status  int
	headers []string
	body    string
	err     error
}

func (s step) roundTrip(r *http.Request) (*http.Response, error) {
	if s.err != nil {
		return nil, s.err
	}
	recorder := httptest.NewRecorder()
	body := s.body
	if body == "" {
		body = problem(s.status, "scripted", "")
	}
	answer(s.status, body, append([]string{"Content-Type", "application/problem+json"}, s.headers...)...)(recorder, r)
	response := recorder.Result()
	response.Request = r
	return response, nil
}

var (
	dialRefused = &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	connReset   = &net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")}
)

// TestRetryableAdvisesRepeatingOnlyWhereItIsSafe runs every kind of failure against a read, a write and a write to a broker, and asserts
// what Retryable advises and that nothing was sent twice: the client never repeats a call.
func TestRetryableAdvisesRepeatingOnlyWhereItIsSafe(t *testing.T) {
	retryAfter := []string{"Retry-After", "0"}
	cases := []struct {
		name                string
		first               step
		read, write, broker bool
	}{
		{"429", step{status: 429}, true, true, true},
		{"502", step{status: 502}, true, false, false},
		{"503", step{status: 503}, true, false, false},
		{"504", step{status: 504}, true, false, false},
		{"503 with Retry-After", step{status: 503, headers: retryAfter}, true, true, false},
		{"503 with Retry-After and outcome_unknown", step{status: 503, headers: retryAfter, body: problem(503, "unknown", `,"outcome_unknown":true`)}, true, false, false},
		{"503 with Retry-After and the key kept", step{status: 503, headers: append([]string{"Idempotency-Key-Kept", "true"}, retryAfter...)}, true, false, false},
		{"404", step{status: 404}, false, false, false},
		{"409", step{status: 409}, false, false, false},
		{"422", step{status: 422}, false, false, false},
		{"connection refused before sending", step{err: dialRefused}, true, true, true},
		{"connection reset after sending", step{err: connReset}, true, false, false},
		{"timeout", step{err: context.DeadlineExceeded}, true, false, false},
	}
	operations := map[string]func(*Client) error{
		"read":  func(c *Client) error { _, err := c.Account.Get(context.Background()); return err },
		"write": func(c *Client) error { _, err := c.Strategies.Enable(context.Background(), "strat-1", nil); return err },
		"broker": func(c *Client) error {
			_, err := c.Positions.Close(context.Background(), "acc-1", "AAPL", nil)
			return err
		},
	}
	for _, c := range cases {
		want := map[string]bool{"read": c.read, "write": c.write, "broker": c.broker}
		for kind, run := range operations {
			var tries atomic.Int32
			client, err := NewClient(WithToken("t"), WithBaseURL("http://127.0.0.1:1"),
				WithHTTPClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					tries.Add(1)
					return c.first.roundTrip(r)
				})}))
			if err != nil {
				t.Fatal(err)
			}

			err = run(client)
			var apiErr *Error
			if !errors.As(err, &apiErr) || apiErr.Retryable() != want[kind] || IsRetryable(err) != want[kind] {
				t.Errorf("%s %s: want Retryable %v, got %+v", kind, c.name, want[kind], err)
				continue
			}
			if tries.Load() != 1 {
				t.Errorf("%s %s: the client sent %d requests, it never repeats a call", kind, c.name, tries.Load())
			}
			if (kind != "read") != (apiErr.IdempotencyKey != "") {
				t.Errorf("%s %s: a write names its key and a read does not: %q", kind, c.name, apiErr.IdempotencyKey)
			}
		}
	}
}

// TestOnlyTheSixOrderAndPositionWritesAreBrokerWrites pins the set that every SDK holds to the stricter rule: placing, modifying and
// cancelling an order, cancelling all orders, closing a position and closing all of them. For these any 5xx and a 408 leave the
// outcome unknown and never advise a repeat; a read and another write keep the ordinary rule.
func TestOnlyTheSixOrderAndPositionWritesAreBrokerWrites(t *testing.T) {
	ctx := context.Background()
	order := CreateOrderInput{}
	operations := []struct {
		name   string
		broker bool
		write  bool
		run    func(*Client) error
	}{
		{"order create", true, true, func(c *Client) error { _, err := c.Orders.Create(ctx, "acc-1", order, nil); return err }},
		{"order modify", true, true, func(c *Client) error { _, err := c.Orders.Modify(ctx, "acc-1", "ord-1", nil, nil); return err }},
		{"order cancel", true, true, func(c *Client) error { _, err := c.Orders.Cancel(ctx, "acc-1", "ord-1", nil); return err }},
		{"cancel all orders", true, true, func(c *Client) error { _, err := c.Orders.CancelAll(ctx, "acc-1", nil); return err }},
		{"position close", true, true, func(c *Client) error { _, err := c.Positions.Close(ctx, "acc-1", "AAPL", nil); return err }},
		{"close all positions", true, true, func(c *Client) error { _, err := c.Positions.CloseAll(ctx, "acc-1", nil); return err }},
		{"another write", false, true, func(c *Client) error { _, err := c.Strategies.Enable(ctx, "strat-1", nil); return err }},
		{"order read", false, false, func(c *Client) error { _, err := c.Orders.Get(ctx, "acc-1", "ord-1", nil); return err }},
		{"orders list", false, false, func(c *Client) error { _, err := c.Orders.List(ctx, "acc-1", nil); return err }},
		{"positions read", false, false, func(c *Client) error { _, err := c.Positions.Get(ctx, "acc-1", "AAPL", nil); return err }},
	}
	retryAfter := []string{"Retry-After", "1"}
	answers := []struct {
		name string
		step step
	}{
		{"500", step{status: 500}},
		{"502", step{status: 502}},
		{"503", step{status: 503}},
		{"503 with Retry-After", step{status: 503, headers: retryAfter}},
		{"504", step{status: 504}},
		{"408", step{status: 408}},
	}
	for _, operation := range operations {
		for _, answer := range answers {
			client, err := NewClient(WithToken("t"), WithBaseURL("http://127.0.0.1:1"),
				WithHTTPClient(&http.Client{Transport: roundTripFunc(answer.step.roundTrip)}))
			if err != nil {
				t.Fatal(err)
			}

			var apiErr *Error
			if !errors.As(operation.run(client), &apiErr) {
				t.Fatalf("%s %s: not an *Error", operation.name, answer.name)
			}
			switch {
			case operation.broker:
				if !apiErr.OutcomeUnknown() || apiErr.Retryable() {
					t.Errorf("%s %s: want outcome unknown and not retryable, got unknown %v retryable %v", operation.name, answer.name, apiErr.OutcomeUnknown(), apiErr.Retryable())
				}
			case !operation.write:
				if apiErr.OutcomeUnknown() {
					t.Errorf("%s %s: a read is never outcome unknown", operation.name, answer.name)
				}
			case answer.name == "500":
				if apiErr.OutcomeUnknown() {
					t.Errorf("%s %s: a 500 of another write is not outcome unknown", operation.name, answer.name)
				}
			case answer.name == "503 with Retry-After":
				if !apiErr.Retryable() || apiErr.OutcomeUnknown() {
					t.Errorf("%s %s: another write may repeat after a 503 with Retry-After", operation.name, answer.name)
				}
			}
		}
	}
}

func TestACancelledCallIsNeverRetryable(t *testing.T) {
	client, err := NewClient(WithToken("t"), WithBaseURL("http://127.0.0.1:1"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := client.Account.Get(ctx); IsRetryable(err) {
		t.Fatalf("a cancelled read must not be retryable: %v", err)
	}
}

func TestATimeoutIsRetryableForAReadAndNotForAWrite(t *testing.T) {
	deadlines := newFakeDeadlines()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		deadlines.fire <- struct{}{}
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL), WithTimeout(30*time.Millisecond), deadlines.option())
	if err != nil {
		t.Fatal(err)
	}

	_, readErr := client.Account.Get(context.Background())
	_, writeErr := client.Strategies.Enable(context.Background(), "strat-1", nil)
	if !IsTimeout(readErr) || !IsRetryable(readErr) || IsOutcomeUnknown(readErr) || !IsTimeout(writeErr) || IsRetryable(writeErr) || !IsOutcomeUnknown(writeErr) {
		t.Fatalf("a timed out read is retryable and a timed out write is not: %v / %v", readErr, writeErr)
	}
}

func TestAStalledBodyIsCutByTheTimeoutAndAWriteIsNotRetryable(t *testing.T) {
	deadlines := newFakeDeadlines()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", "500")
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"id":`))
		w.(http.Flusher).Flush()
		deadlines.fire <- struct{}{}
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL), WithTimeout(100*time.Millisecond), deadlines.option())
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Strategies.Enable(context.Background(), "strat-1", nil)
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("want the error of the timeout, got %v", err)
	}
	if calls.Load() != 1 || !IsTimeout(err) || !IsOutcomeUnknown(err) || IsRetryable(err) || apiErr.IdempotencyKey == "" {
		t.Fatalf("a write whose body stalled was sent %d times (retryable %v): %v", calls.Load(), IsRetryable(err), err)
	}
}

func TestABodyThatFailsToReadOnAWriteIsNotRetryable(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", "500")
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"id":`))
		w.(http.Flusher).Flush()
		connection, _, _ := w.(http.Hijacker).Hijack()
		_ = connection.Close()
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Strategies.Enable(context.Background(), "strat-1", nil)
	var apiErr *Error
	if !errors.As(err, &apiErr) || calls.Load() != 1 || IsRetryable(err) || apiErr.IdempotencyKey == "" {
		t.Fatalf("a write whose body broke off must not be retryable and carries its key: %v after %d", err, calls.Load())
	}
}

// A 2xx the client cannot read (a proxy's HTML page, a cut off JSON) says the API may have done the write: the outcome is unknown.
func TestAnUnreadableSuccessOfAWriteIsAnUnknownOutcomeWithItsKey(t *testing.T) {
	writes := map[string]func(*Client) error{
		"a write that may be previewed": func(c *Client) error { _, err := c.Strategies.Enable(context.Background(), "strat-1", nil); return err },
		"a write the generated code reads": func(c *Client) error {
			_, err := c.Orders.Create(context.Background(), "acc-1", CreateOrderInput{Symbol: "AAPL", Side: OrderSideBuy}, nil)
			return err
		},
		"a plain write": func(c *Client) error {
			_, err := c.Strategies.Create(context.Background(), CreateStrategyInput{Name: "x"}, nil)
			return err
		},
	}
	answers := map[string]func(http.ResponseWriter, *http.Request){
		"HTML":      answer(200, "<html>Sign in</html>", "Content-Type", "text/html"),
		"truncated": answer(200, `{"id":`, "Content-Type", "application/json"),
	}
	for name, write := range writes {
		for body, served := range answers {
			client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){served})
			err := write(client)
			var apiErr *Error
			if !errors.As(err, &apiErr) || !errors.Is(err, ErrDecode) {
				t.Fatalf("%s, %s: want a decode error, got %v", name, body, err)
			}
			if !apiErr.OutcomeUnknown() || apiErr.Retryable() || apiErr.IdempotencyKey == "" || apiErr.IdempotencyKey != recorder.seen()[0].Header.Get("Idempotency-Key") {
				t.Errorf("%s, %s: unknown %v retryable %v key %q", name, body, apiErr.OutcomeUnknown(), apiErr.Retryable(), apiErr.IdempotencyKey)
			}
		}
	}
}

func TestAnUnreadableSuccessOfAReadOrAPreviewIsNotAnUnknownOutcome(t *testing.T) {
	served := answer(200, "<html>Sign in</html>", "Content-Type", "text/html")
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){served, served})

	_, read := client.Account.Get(context.Background())
	_, preview := client.Strategies.PreviewEnable(context.Background(), "strat-1", nil)
	if read == nil || preview == nil || IsOutcomeUnknown(read) || IsOutcomeUnknown(preview) {
		t.Fatalf("nothing changes: %v / %v", read, preview)
	}
}

func TestACancelledWriteThatWasSentIsAnUnknownOutcomeWithItsKey(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cancel()
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Strategies.Enable(ctx, "strat-1", nil)
	var apiErr *Error
	if !errors.As(err, &apiErr) || !errors.Is(err, context.Canceled) || !apiErr.OutcomeUnknown() || apiErr.Retryable() || apiErr.IdempotencyKey == "" {
		t.Fatalf("unexpected error %v", err)
	}
}

// cutOff answers the status line, the headers and the start of the body, then drops the connection.
func cutOffAnswer(status int) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		connection, buffered, _ := w.(http.Hijacker).Hijack()
		_, _ = fmt.Fprintf(buffered, "HTTP/1.1 %d X\r\nContent-Type: application/json\r\nContent-Length: 500\r\nRetry-After: 7\r\n\r\n{\"id\":", status)
		_ = buffered.Flush()
		_ = connection.Close()
	}
}

func TestAnAnswerCutOffIsNoAnswerWhateverItsStatus(t *testing.T) {
	for _, status := range []int{200, 429, 503} {
		served := cutOffAnswer(status)
		client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){served, served, served})
		ctx := context.Background()

		_, read := client.Account.Get(ctx)
		var noAnswer *Error
		if !errors.Is(read, ErrConnection) || !errors.As(read, &noAnswer) || noAnswer.StatusCode != 0 || !IsRetryable(read) || IsOutcomeUnknown(read) {
			t.Errorf("%d read: %v", status, read)
		}
		_, write := client.Strategies.Delete(ctx, "strategy-1", nil)
		if !errors.Is(write, ErrConnection) || IsRetryable(write) || !IsOutcomeUnknown(write) {
			t.Errorf("%d write: %v", status, write)
		}
		_, either := client.Strategies.Enable(ctx, "strategy-1", nil)
		var apiErr *Error
		if !errors.Is(either, ErrConnection) || !errors.As(either, &apiErr) || !apiErr.OutcomeUnknown() || apiErr.IdempotencyKey == "" || apiErr.RetryAfter.Seconds() != 7 {
			t.Errorf("%d write that may be previewed: %v", status, either)
		}
	}
}

// A session answer is small: one that is not is cut off instead of being read into memory whole.
func TestASessionAnswerOverTheCapIsRefusedAndOtherAnswersAreNotCapped(t *testing.T) {
	padding := strings.Repeat("x", 2<<20)
	session := answer(201, `{"subprotocol":"traderspost.v1","endpoints":{},"accounts":[],"limits":{"max_connections":2,"max_subscriptions":25,"max_symbols":100,"max_message_bytes":16384},"padding":"`+padding+`"}`)
	list := answer(200, `{"data":[],"pagination":{"limit":1,"has_more":false,"next_cursor":null},"padding":"`+padding+`"}`)
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){session, list})

	_, err := client.Streaming.Open(context.Background(), nil)
	var apiErr *Error
	if !errors.Is(err, ErrConnection) || !errors.As(err, &apiErr) || apiErr.Retryable() || !apiErr.OutcomeUnknown() || !strings.Contains(err.Error(), "larger than 1048576 bytes") {
		t.Fatalf("want the answer refused as too large, got %v", err)
	}
	if _, err := client.Strategies.List(context.Background(), nil); err != nil {
		t.Fatalf("want another answer of that size read, got %v", err)
	}
}

func TestASessionAnswerOfExactlyTheCapIsReadAndOneByteMoreIsNot(t *testing.T) {
	session := `{"subprotocol":"traderspost.v1","endpoints":{},"accounts":[],"limits":{"max_connections":2,"max_subscriptions":25,"max_symbols":100,"max_message_bytes":16384},"padding":""}`
	sized := func(size int) string {
		return strings.Replace(session, `"padding":""`, `"padding":"`+strings.Repeat("x", size-len(session))+`"`, 1)
	}
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(201, sized(1<<20)), answer(201, sized(1<<20+1))})

	if _, err := client.Streaming.Open(context.Background(), nil); err != nil {
		t.Fatalf("want an answer of exactly the cap read, got %v", err)
	}
	if _, err := client.Streaming.Open(context.Background(), nil); !errors.Is(err, ErrConnection) || !strings.Contains(err.Error(), "larger than 1048576 bytes") {
		t.Fatalf("want one byte more refused, got %v", err)
	}
}

func TestATimeoutOfTheInjectedClientIsAnUnknownOutcomeWithItsKey(t *testing.T) {
	// the shorter of the client's own Timeout and WithTimeout is the one a call gets
	for _, test := range []struct{ client, option, want time.Duration }{
		{client: time.Second, option: time.Minute, want: time.Second},
		{client: time.Minute, option: time.Second, want: time.Second},
	} {
		deadlines := newFakeDeadlines()
		stop := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			deadlines.fire <- struct{}{}
			<-stop
		}))
		client, err := NewClient(WithToken("t"), WithBaseURL(server.URL), WithHTTPClient(&http.Client{Timeout: test.client}), WithTimeout(test.option), deadlines.option())
		if err != nil {
			t.Fatal(err)
		}

		order := CreateOrderInput{Symbol: "AAPL", Side: OrderSideBuy, OrderType: OrderTypeMarket}
		_, err = client.Orders.Create(context.Background(), "a", order, nil, WithIdempotencyKey("mine"))
		close(stop)
		server.Close()

		var apiErr *Error
		if !errors.As(err, &apiErr) || !apiErr.OutcomeUnknown() || apiErr.IdempotencyKey != "mine" {
			t.Fatalf("want an unknown outcome with its key, got %v", err)
		}
		if asked := deadlines.durations(); !slices.Equal(asked, []time.Duration{test.want}) {
			t.Errorf("client %v, option %v: want a deadline of %v, got %v", test.client, test.option, test.want, asked)
		}
	}
}

func TestANegativeTimeoutOfACallIsRefusedBeforeAnythingIsSent(t *testing.T) {
	var sent atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		sent.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}

	order := CreateOrderInput{Symbol: "AAPL", Side: OrderSideBuy, OrderType: OrderTypeMarket}
	_, err = client.Orders.Create(context.Background(), "a", order, nil, WithTimeout(-time.Second))

	if !errors.Is(err, ErrInvalidArgument) || sent.Load() != 0 {
		t.Fatalf("want ErrInvalidArgument and nothing sent, got %v after %d requests", err, sent.Load())
	}
}

func TestAnAnswerCutOffIsNotReportedToOnResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		conn, out, _ := w.(http.Hijacker).Hijack()
		_, _ = out.WriteString("HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: 500\r\n\r\n{\"dry_run\":")
		_ = out.Flush()
		_ = conn.Close()
	}))
	defer server.Close()
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}

	reported := 0
	order := CreateOrderInput{Symbol: "AAPL", Side: OrderSideBuy, OrderType: OrderTypeMarket}
	_, err = client.Orders.Create(context.Background(), "a", order, nil, WithOnResponse(func(info ResponseInfo) { reported = info.StatusCode }))

	if !errors.Is(err, ErrConnection) || reported != 0 {
		t.Fatalf("want no answer reported for %v, got status %d", err, reported)
	}
}

func TestAKeyThatCannotBeAHeaderIsRefusedBeforeAnythingIsSent(t *testing.T) {
	var sent atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		sent.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL))
	if err != nil {
		t.Fatal(err)
	}

	for _, key := range []string{"a\r\nb: c", "line\n", "cl\u00e9", "\u2603", "tab\there"} {
		_, err = client.Strategies.Enable(context.Background(), "strategy-1", nil, WithIdempotencyKey(key))

		var apiErr *Error
		if !errors.Is(err, ErrInvalidArgument) || !errors.As(err, &apiErr) || apiErr.OutcomeUnknown() {
			t.Errorf("%q: want ErrInvalidArgument, got %v", key, err)
		}
	}
	if sent.Load() != 0 {
		t.Fatalf("want nothing sent, got %d requests", sent.Load())
	}
}

func TestAWriteWhoseConnectionNeverOpensInTimeIsNotAnUnknownOutcome(t *testing.T) {
	// It takes the TCP connection into its backlog and never answers the TLS handshake.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := NewClient(WithToken("t"), WithBaseURL("https://"+listener.Addr().String()), WithTimeout(200*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Strategies.Enable(context.Background(), "strategy-1", nil)

	var apiErr *Error
	if !errors.As(err, &apiErr) || !errors.Is(err, ErrTimeout) || apiErr.OutcomeUnknown() {
		t.Fatalf("want a timeout with a known outcome, got %v", err)
	}
}

func TestARoundTripperThatAnswersWithoutABodyOrWithoutAResponseIsAnErrorAndNoPanic(t *testing.T) {
	answers := map[string]func(*http.Request) (*http.Response, error){
		"no body, 200": func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Header: http.Header{}}, nil
		},
		"no body, 404": func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 404, Header: http.Header{}}, nil
		},
		"no response": func(*http.Request) (*http.Response, error) { return nil, nil },
	}
	for name, answer := range answers {
		client, err := NewClient(WithToken("t"), WithHTTPClient(&http.Client{Transport: roundTripFunc(answer)}))
		if err != nil {
			t.Fatal(err)
		}
		_, readErr := client.Account.Get(context.Background())
		_, writeErr := client.Strategies.Enable(context.Background(), "strategy-1", nil)
		if readErr == nil || writeErr == nil {
			t.Errorf("%s: want errors, got %v and %v", name, readErr, writeErr)
		}
		if IsOutcomeUnknown(readErr) || (name != "no body, 404" && !IsOutcomeUnknown(writeErr)) {
			t.Errorf("%s: want the write of unknown outcome and the read not, got %v and %v", name, writeErr, readErr)
		}
	}
}
