package traderspost

import (
	"context"
	"errors"
	"fmt"
	"net/http"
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
		{402, ErrPermission, IsPermission},
		{403, ErrPermission, IsPermission},
		{404, ErrNotFound, IsNotFound},
		{409, ErrConflict, IsConflict},
		{422, ErrValidation, IsValidation},
		{429, ErrRateLimit, IsRateLimit},
		{500, ErrServer, IsServer},
		{400, ErrRequest, nil},
	}
	for _, c := range cases {
		client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(c.status, problem(c.status, "some_code", ""), "Content-Type", "application/problem+json")}, WithMaxRetries(0))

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
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(429, problem(429, "rate_limited", ""), "Content-Type", "application/problem+json", "Retry-After", "7", "X-Request-Id", "req-header")}, WithMaxRetries(0))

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
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(500, body, "Content-Type", "application/problem+json")}, WithMaxRetries(0))

	_, err := client.Account.Get(context.Background())
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Message != "Bad Gateway" || apiErr.RequestID != "req-body" {
		t.Fatalf("unexpected error %+v", apiErr)
	}

	client, _ = newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(500, "<html>oops</html>", "Content-Type", "text/html")}, WithMaxRetries(0))
	_, err = client.Account.Get(context.Background())
	if !errors.As(err, &apiErr) || apiErr.Problem != nil || apiErr.Message != "internal server error" || apiErr.Code != "" {
		t.Fatalf("unexpected error %+v", apiErr)
	}
}

func TestACallWithoutAnAnswerIsAConnectionErrorThatKeepsItsCause(t *testing.T) {
	client, err := NewClient(WithToken("t"), WithBaseURL("http://127.0.0.1:1"), WithMaxRetries(0))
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
	cancelled := &Error{kind: ErrConnection, cause: context.Canceled}
	timedOut := &Error{kind: ErrConnection, cause: context.DeadlineExceeded}
	if cancelled.Retryable() || !timedOut.Retryable() {
		t.Fatal("a cancel is not worth retrying, a timeout is")
	}
}

func TestAProblemThatIsNotExactlyTheDocumentedOneStillGivesItsCodeAndDetail(t *testing.T) {
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(503, `{"code":"maintenance","detail":"Back soon."}`, "Content-Type", "application/problem+json")}, WithMaxRetries(0))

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
	if !IsValidation(&Error{StatusCode: http.StatusUnprocessableEntity}) || !IsRateLimit(NewError(429, "rate_limited", "x")) || !NewError(503, "", "").Retryable() {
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
