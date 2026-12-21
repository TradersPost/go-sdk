package traderspost

import (
	"context"
	"errors"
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

func TestACallSendsItsHeaders(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)})

	if _, err := client.Account.Get(context.Background(), WithHeaders(http.Header{"X-Trace-Id": {"trace-1"}})); err != nil {
		t.Fatal(err)
	}
	if seen := recorder.seen()[0]; seen.Header.Get("X-Trace-Id") != "trace-1" || seen.Header.Get("Authorization") != "Bearer secret-token" {
		t.Fatalf("unexpected headers %v", seen.Header)
	}
}

func TestACallThatSetsAHeaderTheClientOwnsIsRefusedAndNothingIsSent(t *testing.T) {
	for _, name := range []string{"Authorization", "authorization", "Content-Type", "Accept", "User-Agent", "user-agent", "Idempotency-Key", "idempotency-key"} {
		client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)})

		_, err := client.Account.Get(context.Background(), WithHeaders(http.Header{"X-Trace-Id": {"trace-1"}, name: {"mine"}}))
		var got *Error
		if !errors.As(err, &got) || !errors.Is(err, ErrInvalidArgument) || got.StatusCode != 0 {
			t.Fatalf("%s: want an invalid-argument error, got %v", name, err)
		}
		if sent := recorder.seen(); len(sent) != 0 {
			t.Fatalf("%s: a refused call sent %d requests", name, len(sent))
		}
	}
}

func TestAKeyOnAReadOrAPreviewIsRefusedAndNothingIsSent(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)})
	ctx := context.Background()

	calls := map[string]func() error{
		"a read with the option": func() error { _, err := client.Account.Get(ctx, WithIdempotencyKey("k")); return err },
		"a preview with the option": func() error {
			_, err := client.Strategies.PreviewEnable(ctx, "strat-1", nil, WithIdempotencyKey("k"))
			return err
		},
		"a preview with the params": func() error {
			_, err := client.Strategies.PreviewEnable(ctx, "strat-1", &EnableStrategyParams{IdempotencyKey: Ptr("k")})
			return err
		},
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: want an invalid-argument error, got %v", name, err)
		}
	}
	if sent := recorder.seen(); len(sent) != 0 {
		t.Fatalf("a refused call sent %d requests", len(sent))
	}
}

func TestAPreviewSendsNoKeyAtAll(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, `{"dry_run":true,"result":null,"preview":{"would_change":[],"unchanged":[],"not_found":[]}}`)})

	if _, err := client.Strategies.PreviewEnable(context.Background(), "strat-1", nil); err != nil {
		t.Fatal(err)
	}
	seen := recorder.seen()
	if len(seen) != 1 || seen[0].Header.Get("Idempotency-Key") != "" || seen[0].Query["dry_run"][0] != "true" {
		t.Fatalf("a preview is a dry run with no Idempotency-Key, got %+v", seen)
	}
}

func TestACallSendsTheIdempotencyKeyItWasGivenToAWrite(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(500, problem(500, "boom", "")), answer(200, accountJSON)})

	_, err := client.Strategies.Enable(context.Background(), "strat-1", &EnableStrategyParams{IdempotencyKey: Ptr("from-params")}, WithIdempotencyKey("from-the-option"))
	if !IsServer(err) {
		t.Fatalf("want the 500, got %v", err)
	}
	if got := recorder.seen()[0].Header.Get("Idempotency-Key"); got != "from-the-option" {
		t.Fatalf("unexpected key %q", got)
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
