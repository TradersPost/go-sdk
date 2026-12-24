package traderspost

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestEachStatusIsTheKindItNames(t *testing.T) {
	cases := []struct {
		status int
		kind   Kind
		is     func(error) bool
	}{
		{401, ErrAuthentication, IsAuthentication},
		{402, ErrPaymentRequired, IsPaymentRequired},
		{403, ErrPermission, IsPermission},
		{404, ErrNotFound, IsNotFound},
		{409, ErrConflict, IsConflict},
		{422, ErrValidation, IsValidation},
		{429, ErrRateLimit, IsRateLimit},
		{500, ErrServer, IsServer},
		{400, ErrBadRequest, IsBadRequest},
		{405, ErrRequest, nil},
		{410, ErrRequest, nil},
		{413, ErrRequest, nil},
	}
	for _, c := range cases {
		client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(c.status, problem(c.status, "some_code", ""), "Content-Type", "application/problem+json")})

		_, err := client.Account.Get(context.Background())
		var apiErr *Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("%d: want an *Error, got %T: %v", c.status, err, err)
		}
		if apiErr.StatusCode != c.status || apiErr.Code != "some_code" || apiErr.Message != "Detail of some_code." || !errors.Is(err, c.kind) || apiErr.Kind() != c.kind {
			t.Fatalf("%d: unexpected error %+v", c.status, apiErr)
		}
		if c.is != nil && !c.is(err) {
			t.Fatalf("%d: the helper of %s is false", c.status, c.kind)
		}
		if apiErr.Problem == nil || apiErr.Problem.Status != int32(c.status) {
			t.Fatalf("%d: want the problem, got %+v", c.status, apiErr.Problem)
		}
	}
}

func TestAValidationErrorListsTheFieldsAndAnotherKindDoesNotMatch(t *testing.T) {
	extra := `,"errors":[{"field":"quantity","message":"Must be a decimal sent as a string."}]`
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(422, problem(422, "validation_failed", extra), "Content-Type", "application/problem+json")})

	_, err := client.Account.Get(context.Background())
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		t.Fatal(err)
	}
	fields := apiErr.FieldErrors()
	if len(fields) != 1 || fields[0].Field != "quantity" || fields[0].Message != "Must be a decimal sent as a string." {
		t.Fatalf("unexpected fields: %+v", fields)
	}
	if IsNotFound(err) || IsRetryable(err) {
		t.Fatal("a 422 is not a 404 and is not worth retrying")
	}
}

func TestARateLimitCarriesRetryAfterAndTheRequestIDOfTheHeader(t *testing.T) {
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(429, problem(429, "rate_limited", ""), "Content-Type", "application/problem+json", "Retry-After", "7", "X-Request-Id", "req-header")})

	_, err := client.Account.Get(context.Background())
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		t.Fatal(err)
	}
	if apiErr.RetryAfter != 7*time.Second || apiErr.RequestID != "req-header" || !apiErr.Retryable() || !IsRetryable(err) {
		t.Fatalf("unexpected error %+v", apiErr)
	}
	if strings.Contains(err.Error(), "Retry-After") || strings.Contains(err.Error(), "secret-token") {
		t.Fatalf("the message must not hold headers: %s", err)
	}
}

func TestTheMessageFallsBackToTheTitleAndTheStatusAndTheRequestIDToTheProblem(t *testing.T) {
	body := `{"type":"about:blank","title":"Bad Gateway","status":500,"code":"upstream","request_id":"req-body"}`
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(500, body, "Content-Type", "application/problem+json")})

	_, err := client.Account.Get(context.Background())
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Message != "Bad Gateway" || apiErr.RequestID != "req-body" {
		t.Fatalf("unexpected error %+v", apiErr)
	}

	client, _ = newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(500, "<html>oops</html>", "Content-Type", "text/html")})
	_, err = client.Account.Get(context.Background())
	if !errors.As(err, &apiErr) || apiErr.Problem != nil || apiErr.Message != "internal server error" || apiErr.Code != "" {
		t.Fatalf("unexpected error %+v", apiErr)
	}
}

func TestACallWithoutAnAnswerIsAConnectionErrorThatKeepsItsCause(t *testing.T) {
	client, err := NewClient(WithToken("t"), WithBaseURL("http://127.0.0.1:1"))
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Account.Get(context.Background())
	var apiErr *Error
	if !errors.As(err, &apiErr) || !IsConnection(err) || apiErr.StatusCode != 0 || !apiErr.Retryable() || apiErr.Unwrap() == nil {
		t.Fatalf("unexpected error %T %v", err, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = client.Account.Get(ctx)
	if !IsConnection(err) || !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled context must be a connection error wrapping context.Canceled: %v", err)
	}
}

func TestRetryAfterIsSecondsOrADate(t *testing.T) {
	now := time.Date(2026, 1, 2, 15, 4, 5, 0, time.UTC)
	cases := map[string]time.Duration{
		"":                              0,
		"3":                             3 * time.Second,
		"0.5":                           500 * time.Millisecond,
		"-4":                            0,
		"soon":                          0,
		"Fri, 02 Jan 2026 15:04:15 GMT": 10 * time.Second,
		"Fri, 02 Jan 2026 15:00:00 GMT": 0,
	}
	for header, want := range cases {
		if got := parseRetryAfter(header, now); got != want {
			t.Errorf("%q: want %s, got %s", header, want, got)
		}
	}
}

func TestACancelledCallIsNotRetryableButATimeoutIs(t *testing.T) {
	cancelled := &Error{kind: ErrConnection, cause: context.Canceled, retryable: true}
	timedOut := &Error{kind: ErrTimeout, cause: context.DeadlineExceeded, retryable: true}
	if cancelled.Retryable() || !timedOut.Retryable() {
		t.Fatal("a cancel is not worth retrying, a timeout is")
	}
}

func TestAProblemThatIsNotExactlyTheDocumentedOneStillGivesItsCodeAndDetail(t *testing.T) {
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(503, `{"code":"maintenance","detail":"Back soon."}`, "Content-Type", "application/problem+json")})

	_, err := client.Account.Get(context.Background())
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Code != "maintenance" || apiErr.Message != "Back soon." {
		t.Fatalf("unexpected error %+v", apiErr)
	}
}

func TestAnErrorBuiltByNewErrorHasTheKindOfItsStatus(t *testing.T) {
	notFound := NewError(http.StatusNotFound, "not_found", "No strategy with that id exists on this account.")
	if !IsNotFound(notFound) || IsValidation(notFound) || notFound.Retryable() {
		t.Fatalf("unexpected kind %s", notFound.Kind())
	}
	if !IsValidation(&Error{StatusCode: http.StatusUnprocessableEntity}) || !IsRateLimit(NewError(429, "rate_limited", "x")) || !NewError(429, "", "").Retryable() || NewError(503, "", "").Retryable() {
		t.Fatal("a literal or NewError must follow its status")
	}
	if !IsConnection(NewError(0, "", "no answer")) {
		t.Fatal("status 0 is a connection error")
	}
	var wrapped error = fmt.Errorf("desk: %w", notFound)
	var apiErr *Error
	if !errors.As(wrapped, &apiErr) || apiErr.Code != "not_found" {
		t.Fatal("errors.As must find it")
	}
}

// TestOutcomeUnknownIsTrueOnlyForAWriteThatMayHaveBeenApplied is the matrix of Retryable and OutcomeUnknown: they are never both true,
// and OutcomeUnknown is never true for a read or for a failure before the request was sent, and by the status alone for no 4xx but 408
// and a 409 that is or may be idempotency_in_progress; a 4xx whose answer to a write says outcome_unknown: true is unknown too.
func TestOutcomeUnknownIsTrueOnlyForAWriteThatMayHaveBeenApplied(t *testing.T) {
	cases := []struct {
		name      string
		method    string
		status    int
		headers   map[string]string
		body      string
		retryable bool
		unknown   bool
	}{
		{"a read after a 502", http.MethodGet, 502, nil, "", true, false},
		{"a read after a 503", http.MethodGet, 503, nil, "", true, false},
		{"a read after a 408", http.MethodGet, 408, nil, "", false, false},
		{"a write after a bare 502", http.MethodPost, 502, nil, "", false, true},
		{"a write after a bare 503", http.MethodPost, 503, nil, "", false, true},
		{"a write after a bare 504", http.MethodDelete, 504, nil, "", false, true},
		{"a write after a 408", http.MethodPut, 408, nil, "", false, true},
		{"a write after a 503 that says to wait", http.MethodPost, 503, map[string]string{"Retry-After": "2"}, "", true, false},
		{"a write after a 503 that kept the key", http.MethodPost, 503, map[string]string{"Retry-After": "2", "Idempotency-Key-Kept": "true"}, "", false, true},
		{"a write after a 503 that says outcome_unknown", http.MethodPatch, 503, map[string]string{"Retry-After": "2"}, `{"outcome_unknown":true}`, false, true},
		{"a write after a 429", http.MethodPost, 429, nil, "", true, false},
		{"a write after a 400", http.MethodPost, 400, nil, "", false, false},
		{"a write after a 409 without a code", http.MethodPost, 409, nil, "", false, true},
		{"a write after a 422", http.MethodPost, 422, nil, "", false, false},
		{"a write after a 500", http.MethodPost, 500, nil, "", false, false},
		{"a write after a 500 that says outcome_unknown", http.MethodPost, 500, nil, `{"outcome_unknown":true}`, false, true},
		{"a write after a 422 that says outcome_unknown", http.MethodPatch, 422, nil, `{"outcome_unknown":true}`, false, true},
		{"a read after a 422 that says outcome_unknown", http.MethodGet, 422, nil, `{"outcome_unknown":true}`, false, false},
	}
	for _, c := range cases {
		request, _ := http.NewRequest(c.method, "https://api.example.test/v1/x", nil)
		header := http.Header{}
		for name, value := range c.headers {
			header.Set(name, value)
		}
		response := &http.Response{StatusCode: c.status, Header: header, Request: request}
		got := newAPIError(response, []byte(c.body))
		if got.Retryable() != c.retryable || got.OutcomeUnknown() != c.unknown || (got.Retryable() && got.OutcomeUnknown()) {
			t.Errorf("%s: want retryable %v, outcome unknown %v, got %v, %v", c.name, c.retryable, c.unknown, got.Retryable(), got.OutcomeUnknown())
		}
	}

	// An order or position write: any 5xx and a 408 is unknown and never retryable, with or without Retry-After; a 429 is retryable, a 4xx is neither.
	for _, c := range []struct {
		name    string
		status  int
		headers map[string]string
		unknown bool
	}{
		{"a broker write after a 500", 500, nil, true},
		{"a broker write after a 502", 502, nil, true},
		{"a broker write after a bare 503", 503, nil, true},
		{"a broker write after a 503 with Retry-After", 503, map[string]string{"Retry-After": "2"}, true},
		{"a broker write after a 504", 504, nil, true},
		{"a broker write after a 408", 408, nil, true},
		{"a broker write after a 429", 429, nil, false},
		{"a broker write after a 409 without a code", 409, nil, true},
	} {
		request, _ := http.NewRequestWithContext(neverRepeat(context.Background()), http.MethodPost, "https://api.example.test/v1/x", nil)
		header := http.Header{}
		for name, value := range c.headers {
			header.Set(name, value)
		}
		got := newAPIError(&http.Response{StatusCode: c.status, Header: header, Request: request}, nil)
		if got.OutcomeUnknown() != c.unknown || (c.unknown && got.Retryable()) || (c.status == 429 && !got.Retryable()) {
			t.Errorf("%s: want outcome unknown %v, got unknown %v retryable %v", c.name, c.unknown, got.OutcomeUnknown(), got.Retryable())
		}
	}

	timeout := context.DeadlineExceeded
	for _, c := range []struct {
		name    string
		method  string
		err     error
		unknown bool
	}{
		{"a write that timed out", http.MethodPost, timeout, true},
		{"a write that was reset", http.MethodPost, errors.New("read: connection reset by peer"), true},
		{"a write that was cancelled", http.MethodPost, context.Canceled, true},
		{"a write refused at the dial", http.MethodPost, &net.OpError{Op: "dial", Err: errors.New("connection refused")}, false},
		{"a read that timed out", http.MethodGet, timeout, false},
	} {
		request, _ := http.NewRequest(c.method, "https://api.example.test/v1/x", nil)
		if got := outcomeOf(request, nil, c.err).outcomeUnknown(); got != c.unknown {
			t.Errorf("%s: want outcome unknown %v, got %v", c.name, c.unknown, got)
		}
	}

	if !IsOutcomeUnknown(&Error{outcomeUnknown: true}) || IsOutcomeUnknown(errors.New("other")) || (&Error{}).OutcomeUnknown() {
		t.Error("IsOutcomeUnknown follows the Error")
	}
}

func TestAMemberAddedToAnEntryOfAProblemKeepsTheProblem(t *testing.T) {
	body := `{"type":"about:blank","title":"t","status":422,"code":"validation_failed","errors":[{"field":"name","message":"too long","hint":"new"},{"code":"invalid_ticker","title":"Ticker","description":"d","hint":"new"}]}`
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(422, body, "Content-Type", "application/problem+json")})

	_, err := client.Account.Get(context.Background())
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Problem == nil || len(apiErr.Problem.Errors) != 2 {
		t.Fatalf("the problem was lost: %+v", err)
	}
	if fields := apiErr.FieldErrors(); len(fields) != 1 || fields[0].Field != "name" || fields[0].Message != "too long" {
		t.Fatalf("unexpected fields %+v", fields)
	}
	if signal := apiErr.Problem.Errors[1].SignalError; signal == nil || signal.Code != "invalid_ticker" {
		t.Fatalf("unexpected signal error %+v", apiErr.Problem.Errors[1])
	}
}

// The 409 of a key in progress has a code: one that cannot be read may have been it.
func TestAWriteAnswered409WithoutAReadableCodeIsOfUnknownOutcome(t *testing.T) {
	for body, unknown := range map[string]bool{"": true, `{"code":"idempotency_in_prog`: true, "<html>": true, "{}": true, `{"code":"position_close_in_progress"}`: false} {
		request := httptest.NewRequest(http.MethodPost, "https://api.example/v1/orders", nil)
		request.Header.Set("Idempotency-Key", "k-1")
		err := newAPIError(&http.Response{StatusCode: http.StatusConflict, Header: http.Header{}, Request: request}, []byte(body))
		if err.OutcomeUnknown() != unknown || err.Retryable() || err.IdempotencyKey != "k-1" {
			t.Errorf("%q: want unknown %v with the key and no retry, got %v, %v, %q", body, unknown, err.OutcomeUnknown(), err.Retryable(), err.IdempotencyKey)
		}
	}
}

// A body under an encoding nothing here undoes may have said that the outcome is unknown, so Retry-After does not make it repeatable.
func TestA5xxWhoseCompressedBodyCannotBeReadLeavesAWriteOfUnknownOutcome(t *testing.T) {
	cases := map[string]struct {
		encoding, body string
		unknown        bool
	}{
		"br":                         {"br", "\x0b\x02\x80abc", true},
		"deflate":                    {"deflate", "\x78\x9c\x01\x02", true},
		"identity, br":               {"identity, br", "\x0b\x02\x80abc", true},
		"an encoding nothing knows":  {"x-odd", "???", true},
		"a name only, body as it is": {"br", `{"status":503}`, false},
		"identity":                   {"identity", "unavailable", false},
	}
	for name, test := range cases {
		reply := answer(503, test.body, "Content-Encoding", test.encoding, "Retry-After", "5")
		client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){reply, reply})
		_, writeErr := client.Strategies.Enable(context.Background(), "strategy-1", nil)
		if IsOutcomeUnknown(writeErr) != test.unknown || IsRetryable(writeErr) == test.unknown {
			t.Errorf("%s: unknown %v, retryable %v: %v", name, IsOutcomeUnknown(writeErr), IsRetryable(writeErr), writeErr)
		}
		_, readErr := client.Account.Get(context.Background())
		if IsOutcomeUnknown(readErr) || !IsRetryable(readErr) {
			t.Errorf("%s: a read is safe to repeat: %v", name, readErr)
		}
	}
}
