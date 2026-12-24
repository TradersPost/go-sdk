package traderspost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
)

// recorder is a server that answers each request with the next function of its script (the last one repeats) and keeps what it was sent.
type recorder struct {
	mu       sync.Mutex
	requests []seenRequest
	script   []func(http.ResponseWriter, *http.Request)
}

type seenRequest struct {
	Method string
	Path   string
	Query  map[string][]string
	Header http.Header
	Body   string
}

func (r *recorder) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	r.mu.Lock()
	r.requests = append(r.requests, seenRequest{Method: req.Method, Path: req.URL.Path, Query: req.URL.Query(), Header: req.Header.Clone(), Body: string(body)})
	index := min(len(r.requests), len(r.script)) - 1
	handler := r.script[index]
	r.mu.Unlock()
	handler(w, req)
}

func (r *recorder) seen() []seenRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]seenRequest(nil), r.requests...)
}

func answer(status int, body string, headers ...string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		for i := 0; i+1 < len(headers); i += 2 {
			w.Header().Set(headers[i], headers[i+1])
		}
		if w.Header().Get("Content-Type") == "" {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

func problem(status int, code string, extra string) string {
	return `{"type":"about:blank","title":"Title","status":` + itoa(status) + `,"code":"` + code + `","detail":"Detail of ` + code + `."` + extra + `}`
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func newTestClient(t *testing.T, script []func(http.ResponseWriter, *http.Request), options ...Option) (*Client, *recorder) {
	t.Helper()
	recorder := &recorder{script: script}
	server := httptest.NewServer(recorder)
	t.Cleanup(server.Close)
	client, err := NewClient(append([]Option{WithToken("secret-token"), WithBaseURL(server.URL)}, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	return client, recorder
}

const accountJSON = `{"id":"9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26","name":"Wage Capital","status":"active","timezone":"America/New_York","is_active":true}`

func TestACallSendsTheTokenAndTheUserAgentAndReadsTheModel(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)}, WithUserAgentSuffix("my-bot/2.0"))

	account, err := client.Account.Get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if account.Name != "Wage Capital" || !account.IsActive {
		t.Fatalf("unexpected account: %+v", account)
	}
	seen := recorder.seen()[0]
	if seen.Header.Get("Authorization") != "Bearer secret-token" {
		t.Fatalf("unexpected Authorization %q", seen.Header.Get("Authorization"))
	}
	if !strings.HasPrefix(seen.Header.Get("User-Agent"), "traderspost-go/") || !strings.HasSuffix(seen.Header.Get("User-Agent"), " my-bot/2.0") {
		t.Fatalf("unexpected User-Agent %q", seen.Header.Get("User-Agent"))
	}
	if seen.Header.Get("Idempotency-Key") != "" {
		t.Fatal("a read must not carry an Idempotency-Key")
	}
}

func TestAnAnswerWithAMemberOrAnEnumValueOfALaterVersionIsStillRead(t *testing.T) {
	body := `{"id":"9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26","name":"Wage Capital","status":"a_status_added_later","timezone":"America/New_York","is_active":true,"added_later":{"nested":true}}`
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, body)})

	account, err := client.Account.Get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if account.Name != "Wage Capital" {
		t.Fatalf("unexpected account: %+v", account)
	}
}

func TestAWriteThatMayBePreviewedAnswersTheResultAndThePreviewIsAnotherMethod(t *testing.T) {
	written := `{"dry_run":false,"result":{"id":"8f0c2b6e-4a1d-4f7e-9c35-2d1e7a9b0c11","enabled":true,"changed":true},"preview":null}`
	previewed := `{"dry_run":true,"result":null,"preview":{"would_change":[{"id":"b80bb774-0288-4fda-81f2-01890375a60c","name":"Momentum"}],"unchanged":[],"not_found":[]}}`
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, written), answer(200, previewed)})
	ctx := context.Background()

	result, err := client.Strategies.Enable(ctx, "strat-1", &EnableStrategyParams{IdempotencyKey: Ptr("key-123")})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Enabled || !result.Changed {
		t.Fatalf("unexpected result: %+v", result)
	}
	preview, err := client.Strategies.PreviewEnable(ctx, "strat-1", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(preview.WouldChange) != 1 || preview.WouldChange[0].Name != "Momentum" {
		t.Fatalf("unexpected preview: %+v", preview)
	}

	seen := recorder.seen()
	if seen[0].Method != "POST" || seen[0].Path != "/v1/strategies/strat-1/enable" || seen[0].Header.Get("Idempotency-Key") != "key-123" {
		t.Fatalf("unexpected first request: %+v", seen[0])
	}
	if got := seen[0].Query["dry_run"]; len(got) != 0 && got[0] != "false" {
		t.Fatalf("the write must not be a dry run: %v", got)
	}
	if seen[1].Query["dry_run"][0] != "true" || seen[1].Header.Get("Idempotency-Key") != "" {
		t.Fatalf("unexpected second request: %+v", seen[1])
	}
}

func TestTheOtherAnswerOfAWriteThanTheOneAskedForIsAnError(t *testing.T) {
	previewed := `{"dry_run":true,"result":null,"preview":{"would_change":[],"unchanged":[],"not_found":[]}}`
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, previewed)})

	_, err := client.Strategies.Enable(context.Background(), "strat-1", nil)
	var apiErr *Error
	if !errors.As(err, &apiErr) || !errors.Is(err, ErrDecode) {
		t.Fatalf("want a decode error, got %T: %v", err, err)
	}
	if !apiErr.OutcomeUnknown() || apiErr.IdempotencyKey == "" {
		t.Fatalf("the write was answered with something else: its outcome is unknown: %+v", apiErr)
	}
}

func TestCreatingAnOrderSendsTheQuantityAsAStringAndReadsTheCreatedAnswer(t *testing.T) {
	created, err := os.ReadFile("testdata/order_created.json")
	if err != nil {
		t.Fatal(err)
	}
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(201, string(created))})

	input := CreateOrderInput{Symbol: "AAPL", Side: OrderSideBuy, OrderType: OrderTypeLimit, Quantity: Ptr(Decimal("10")), LimitPrice: Ptr(Decimal("190.50")), TimeInForce: Ptr(TimeInForceInputDay)}
	order, err := client.Orders.Create(context.Background(), "acc-1", input, nil)
	if err != nil {
		t.Fatal(err)
	}
	if order.Order.Symbol != "AAPL" || order.Status != "submitted" {
		t.Fatalf("unexpected order: %+v", order)
	}

	seen := recorder.seen()[0]
	var sent map[string]any
	if err := json.Unmarshal([]byte(seen.Body), &sent); err != nil {
		t.Fatal(err)
	}
	if sent["quantity"] != "10" || sent["limit_price"] != "190.50" || sent["symbol"] != "AAPL" {
		t.Fatalf("unexpected body: %s", seen.Body)
	}
	if seen.Header.Get("Idempotency-Key") == "" || seen.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("unexpected headers: %v", seen.Header)
	}
}

func TestAListAllWalksEveryPage(t *testing.T) {
	page := func(name string, hasMore bool, next string) func(http.ResponseWriter, *http.Request) {
		cursor := "null"
		if next != "" {
			cursor = `"` + next + `"`
		}
		more := "false"
		if hasMore {
			more = "true"
		}
		return answer(200, `{"data":[`+strategyJSON(name)+`],"pagination":{"limit":1,"has_more":`+more+`,"next_cursor":`+cursor+`}}`)
	}
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){page("Momentum", true, "page2"), page("Mean reversion", false, "")})

	var names []string
	for strategy, err := range client.Strategies.ListAll(context.Background(), &ListStrategiesParams{Limit: Ptr(int32(1))}) {
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, strategy.Name)
	}
	if len(names) != 2 || names[0] != "Momentum" || names[1] != "Mean reversion" {
		t.Fatalf("want both pages, got %v", names)
	}
	seen := recorder.seen()
	if len(seen) != 2 || seen[0].Query["limit"][0] != "1" || len(seen[0].Query["cursor"]) != 0 || seen[1].Query["cursor"][0] != "page2" {
		t.Fatalf("unexpected requests: %+v", seen)
	}
}

func TestAListAllEndsWithTheFirstError(t *testing.T) {
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(403, problem(403, "insufficient_scope", ""), "Content-Type", "application/problem+json")})

	count := 0
	for _, err := range client.Strategies.ListAll(context.Background(), nil) {
		count++
		if !IsPermission(err) {
			t.Fatalf("want a permission error, got %v", err)
		}
	}
	if count != 1 {
		t.Fatalf("want one yield, got %d", count)
	}
}

func TestTheGroupsOfTheClientCanBeReplacedInATest(t *testing.T) {
	client := &Client{Account: fakeAccount{}}

	account, err := client.Account.Get(context.Background())
	if err != nil || account.Name != "Fake" {
		t.Fatalf("unexpected: %+v %v", account, err)
	}
}

type fakeAccount struct{ AccountAPI }

func (fakeAccount) Get(context.Context, ...CallOption) (*AccountDetails, error) {
	return &AccountDetails{Name: "Fake"}, nil
}

// strategyJSON is a strategy of the API's examples, named name.
func strategyJSON(name string) string {
	raw, err := os.ReadFile("testdata/strategy.json")
	if err != nil {
		panic(err)
	}
	var strategy map[string]any
	if err := json.Unmarshal(raw, &strategy); err != nil {
		panic(err)
	}
	strategy["name"] = name
	body, _ := json.Marshal(strategy)
	return string(body)
}

func TestAnOptionalBodyThatIsNotSetIsSentAsAnEmptyObject(t *testing.T) {
	session := `{"id":"s","expires_at":"2026-01-02T15:04:05Z"}`
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(201, session)})

	_, _ = client.Streaming.Open(context.Background(), nil)
	if got := strings.TrimSpace(recorder.seen()[0].Body); got != "{}" {
		t.Fatalf("want {}, got %q", got)
	}
}

func TestUnsetFieldsOfABodyAreOmitted(t *testing.T) {
	input := CreateOrderInput{Symbol: "AAPL", Side: OrderSideBuy, OrderType: OrderTypeMarket, Quantity: Ptr(Decimal("10"))}
	body, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != `{"symbol":"AAPL","side":"buy","quantity":"10","order_type":"market"}` {
		t.Fatalf("unexpected body %s", body)
	}
}

func TestANullableFieldIsLeftOutWhenNilAndSentAsNullOnlyWhenToldSo(t *testing.T) {
	var input BuildSignalInput
	body, err := json.Marshal(input)
	if err != nil || strings.Contains(string(body), "strategy_id") {
		t.Fatalf("a nil nullable field must be left out: %s %v", body, err)
	}

	input.SetStrategyIdNull()
	body, err = json.Marshal(input)
	if err != nil || !strings.Contains(string(body), `"strategy_id":null`) {
		t.Fatalf("want an explicit null, got %s %v", body, err)
	}

	input.StrategyId = Ptr("0194d2a0-0000-7000-8000-000000000001")
	body, err = json.Marshal(input)
	if err != nil || !strings.Contains(string(body), `"strategy_id":"0194d2a0-0000-7000-8000-000000000001"`) {
		t.Fatalf("a value wins over the null: %s %v", body, err)
	}
}

func TestANullInAnAnswerIsANilPointer(t *testing.T) {
	var page Pagination
	if err := json.Unmarshal([]byte(`{"limit":10,"has_more":false,"next_cursor":null}`), &page); err != nil || page.NextCursor != nil {
		t.Fatalf("want a nil cursor, got %+v %v", page, err)
	}
}

func TestAnEnumValueOfALaterVersionIsKeptAndWrittenBack(t *testing.T) {
	var side OrderSide
	if err := json.Unmarshal([]byte(`"swap"`), &side); err != nil || side != "swap" || side.IsValid() {
		t.Fatalf("want the raw value, got %q %v", side, err)
	}
	back, _ := json.Marshal(side)
	if string(back) != `"swap"` {
		t.Fatalf("want the raw value back, got %s", back)
	}
}

func TestTheResponseOfACallCanBeCaptured(t *testing.T) {
	written := `{"dry_run":false,"result":{"id":"8f0c2b6e-4a1d-4f7e-9c35-2d1e7a9b0c11","enabled":true,"changed":true},"preview":null}`
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, written, "Idempotent-Replayed", "true", "X-Request-Id", "req-1", "RateLimit-Limit", "60", "RateLimit-Remaining", "59")})

	var info ResponseInfo
	if _, err := client.Strategies.Enable(CaptureResponse(context.Background(), &info), "strat-1", nil); err != nil {
		t.Fatal(err)
	}
	if !info.Replayed || info.RequestID != "req-1" || info.StatusCode != 200 || info.RateLimitLimit != 60 || info.RateLimitRemaining != 59 || info.RateLimitReset != -1 {
		t.Fatalf("unexpected info %+v", info)
	}
}

func TestADecodeFailureCarriesTheRealStatus(t *testing.T) {
	client, _ := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, `{"id": 5}`)})

	_, err := client.Account.Get(context.Background())
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.StatusCode != 200 || !errors.Is(err, ErrDecode) {
		t.Fatalf("unexpected error %+v", err)
	}
}

func TestThePathOfTheBaseURLIsAPrefixOfEveryPath(t *testing.T) {
	recorder := &recorder{script: []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)}}
	server := httptest.NewServer(recorder)
	t.Cleanup(server.Close)
	for _, base := range []string{server.URL + "/tp", server.URL + "/tp/"} {
		client, err := NewClient(WithToken("t"), WithBaseURL(base))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.Account.Get(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	for _, seen := range recorder.seen() {
		if seen.Path != "/tp/v1/account" {
			t.Errorf("a base URL at /tp reaches /tp/v1/account, got %q", seen.Path)
		}
	}
}

func TestANullMemberOfAnOrderIsSentLikeOneLeftOutAndASettingKeepsItsNull(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(500, "{}")})
	ctx := context.Background()

	left := CreateOrderInput{Symbol: "AAPL", Side: OrderSideBuy, OrderType: OrderTypeMarket, Quantity: Ptr(Decimal("1"))}
	null := left
	null.SetLimitPriceNull()
	_, _ = client.Orders.Create(ctx, "acc-1", left, nil)
	_, _ = client.Orders.Create(ctx, "acc-1", null, nil)
	modify := &ModifyOrderInput{}
	modify.SetStopPriceNull()
	_, _ = client.Orders.Modify(ctx, "acc-1", "ord-1", modify, nil)
	settings := &UpdateStrategyInput{}
	settings.SetQuantityNull()
	_, _ = client.Strategies.Update(ctx, "st-1", settings, nil)

	seen := recorder.seen()
	if seen[0].Body != seen[1].Body {
		t.Errorf("want the same bytes, got %s and %s", seen[0].Body, seen[1].Body)
	}
	if strings.Contains(seen[2].Body, "stop_price") {
		t.Errorf("want no null member of a change of an order, got %s", seen[2].Body)
	}
	if !strings.Contains(seen[3].Body, `"quantity":null`) {
		t.Errorf("want the null of a setting kept, got %s", seen[3].Body)
	}
}

func TestABaseURLThatIsNotAnHTTPAddressIsAConfigurationError(t *testing.T) {
	for _, address := range []string{"localhost:8080", "api.dev.example", "https://"} {
		if _, err := NewClient(WithToken("t"), WithBaseURL(address)); !errors.Is(err, ErrConfiguration) {
			t.Errorf("%q: want ErrConfiguration, got %v", address, err)
		}
	}
}

func TestATokenOrUserAgentThatIsNotPrintableASCIIIsRefused(t *testing.T) {
	for _, bad := range []string{"s3cret\u2019", "s3cret\u00e9", "s3cret\r\nx: y", "s3cret\tx"} {
		for name, options := range map[string][]Option{
			"token":  {WithToken(bad)},
			"suffix": {WithToken("t"), WithUserAgentSuffix(bad)},
		} {
			_, err := NewClient(options...)
			if !errors.Is(err, ErrConfiguration) || strings.Contains(fmt.Sprint(err), "s3cret") {
				t.Errorf("%s %q: want ErrConfiguration that does not repeat it, got %v", name, bad, err)
			}
		}

		client, err := NewClient(WithTokenProvider(func(context.Context) (string, error) { return bad, nil }), WithBaseURL("http://127.0.0.1:1"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.Strategies.Enable(context.Background(), "strategy-1", nil)

		var apiErr *Error
		if !errors.Is(err, ErrConfiguration) || !errors.As(err, &apiErr) || apiErr.OutcomeUnknown() || strings.Contains(fmt.Sprint(err), "s3cret") {
			t.Errorf("provider %q: got %v", bad, err)
		}
	}
}
