package traderspost

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestACallTakesItsOwnTimeoutWhichBeatsTheDefaultOfTheClient(t *testing.T) {
	deadlines := newFakeDeadlines()
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		deadlines.fire <- struct{}{}
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(WithToken("t"), WithBaseURL(server.URL), WithTimeout(time.Minute), deadlines.option())
	if err != nil {
		t.Fatal(err)
	}

	_, err = client.Account.Get(context.Background(), WithTimeout(30*time.Millisecond))
	if !IsTimeout(err) {
		t.Fatalf("want the timeout of the call, got %v", err)
	}
	if asked := deadlines.durations(); len(asked) != 1 || asked[0] != 30*time.Millisecond {
		t.Fatalf("the call's timeout replaces the client's minute, the timer was asked for %v", asked)
	}
}

func TestACallSendsItsHeadersButNeverReplacesTheOnesTheClientOwns(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)})

	_, err := client.Account.Get(context.Background(), WithHeaders(http.Header{"X-Trace-Id": {"trace-1"}, "Authorization": {"Bearer other"}, "Accept": {"text/plain"}, "Idempotency-Key": {"mine"}}))
	if err != nil {
		t.Fatal(err)
	}
	seen := recorder.seen()[0]
	if seen.Header.Get("X-Trace-Id") != "trace-1" || seen.Header.Get("Authorization") != "Bearer secret-token" || seen.Header.Get("Accept") == "text/plain" || seen.Header.Get("Idempotency-Key") != "" {
		t.Fatalf("unexpected headers %v", seen.Header)
	}
}

func TestACallSendsTheIdempotencyKeyItWasGivenAndAReadIgnoresIt(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(500, problem(500, "boom", "")), answer(200, accountJSON)})

	_, err := client.Strategies.Enable(context.Background(), "strat-1", &EnableStrategyParams{IdempotencyKey: Ptr("from-params")}, WithIdempotencyKey("from-the-option"))
	if !IsServer(err) {
		t.Fatalf("want the 500, got %v", err)
	}
	if _, err := client.Account.Get(context.Background(), WithIdempotencyKey("ignored")); err != nil {
		t.Fatal(err)
	}
	seen := recorder.seen()
	if seen[0].Header.Get("Idempotency-Key") != "from-the-option" || seen[1].Header.Get("Idempotency-Key") != "" {
		t.Fatalf("unexpected keys %q %q", seen[0].Header.Get("Idempotency-Key"), seen[1].Header.Get("Idempotency-Key"))
	}
}

func TestACallTellsTheFinalAnswerToOnResponseAlsoWhenItIsAnError(t *testing.T) {
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){
		answer(200, accountJSON, "X-Request-Id", "req-1"),
		answer(404, problem(404, "not_found", ""), "X-Request-Id", "req-2", "Content-Type", "application/problem+json"),
	})

	var got []ResponseInfo
	record := WithOnResponse(func(info ResponseInfo) { got = append(got, info) })
	if _, err := client.Account.Get(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Account.Get(context.Background(), record); !IsNotFound(err) {
		t.Fatalf("want a 404, got %v", err)
	}
	if len(got) != 2 || got[0].StatusCode != 200 || got[0].RequestID != "req-1" || got[1].StatusCode != 404 || got[1].RequestID != "req-2" {
		t.Fatalf("unexpected answers %+v", got)
	}
}

func TestACallWithoutOptionsIsTheCallItWas(t *testing.T) {
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)})

	if _, err := client.Account.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	var _ Option = WithTimeout(time.Second)
	var _ CallOption = WithTimeout(time.Second)
}
