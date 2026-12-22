// Contract tests: the client against the mock of the TradersPost API in contract/server.js. They check what the
// client puts on the wire and how it reads the answers. They skip unless CONTRACT_BASE_URL is set (CI sets it).
package contracttest_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"regexp"
	"sync/atomic"
	"testing"
	"time"

	traderspost "github.com/TradersPost/traderspost-go-sdk"
)

const token = "contract-test-token"

type recorded struct {
	Method  string            `json:"method"`
	Path    string            `json:"path"`
	Headers map[string]string `json:"headers"`
	Query   map[string]string `json:"query"`
}

func baseURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("CONTRACT_BASE_URL")
	if url == "" {
		t.Skip("CONTRACT_BASE_URL is not set: start `node contract/server.js 8089` and set it to http://127.0.0.1:8089")
	}
	return url
}

func newClient(t *testing.T, options ...traderspost.Option) *traderspost.Client {
	t.Helper()
	client, err := traderspost.NewClient(append([]traderspost.Option{traderspost.WithToken(token), traderspost.WithBaseURL(baseURL(t))}, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func mock(t *testing.T, path string) []byte {
	t.Helper()
	response, err := http.Get(baseURL(t) + path)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func requests(t *testing.T) []recorded {
	t.Helper()
	var seen []recorded
	if err := json.Unmarshal(mock(t, "/__requests"), &seen); err != nil {
		t.Fatal(err)
	}
	return seen
}

func TestAccountGetParsesTheAccount(t *testing.T) {
	account, err := newClient(t).Account.Get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if account.Id != "9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26" || account.Name != "Wage Capital" || !account.IsActive || account.Timezone != "America/New_York" {
		t.Fatalf("unexpected account: %+v", account)
	}
}

func TestTheTokenIsRequiredAtConstruction(t *testing.T) {
	t.Setenv(traderspost.TokenEnvironmentVariable, "")
	if _, err := traderspost.NewClient(traderspost.WithBaseURL("http://127.0.0.1:1")); !errors.Is(err, traderspost.ErrMissingToken) {
		t.Fatalf("want ErrMissingToken, got %v", err)
	}

	t.Setenv(traderspost.TokenEnvironmentVariable, token)
	client, err := traderspost.NewClient(traderspost.WithBaseURL(baseURL(t)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Account.Get(context.Background()); err != nil {
		t.Fatalf("the token of the environment must work: %v", err)
	}
}

func TestAWrongTokenIsAnAuthenticationError(t *testing.T) {
	client := newClient(t, traderspost.WithToken("wrong-token"))

	_, err := client.Account.Get(context.Background())
	var apiErr *traderspost.Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("want a *traderspost.Error, got %T: %v", err, err)
	}
	if !traderspost.IsAuthentication(err) || !errors.Is(err, traderspost.ErrAuthentication) || traderspost.IsNotFound(err) {
		t.Fatalf("want an authentication error: %v", err)
	}
	if apiErr.StatusCode != 401 || apiErr.Code != "invalid_token" || apiErr.Message != "The access token is not valid." || apiErr.RequestID != "7a37f7ba-9385-4701-98a5-f0f9de716dcf" {
		t.Fatalf("unexpected error: %+v", apiErr)
	}
	if apiErr.Problem == nil || apiErr.Problem.Status != 401 {
		t.Fatalf("want the problem, got %+v", apiErr.Problem)
	}
}

func TestEveryWriteSendsAnIdempotencyKeyAndTheUserAgent(t *testing.T) {
	mock(t, "/__reset")
	client := newClient(t, traderspost.WithUserAgentSuffix("contract/1.0"))
	ctx := context.Background()

	result, err := client.Strategies.Enable(ctx, "strat-1", &traderspost.EnableStrategyParams{IdempotencyKey: traderspost.Ptr("key-123")})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Enabled || !result.Changed {
		t.Fatalf("unexpected result: %+v", result)
	}
	if _, err := client.Strategies.Enable(ctx, "strat-1", nil); err != nil {
		t.Fatal(err)
	}

	seen := requests(t)
	if len(seen) != 2 || seen[0].Method != "POST" || seen[0].Path != "/v1/strategies/strat-1/enable" {
		t.Fatalf("unexpected requests: %+v", seen)
	}
	if seen[0].Headers["idempotency-key"] != "key-123" || seen[0].Headers["authorization"] != "Bearer "+token {
		t.Fatalf("unexpected headers: %+v", seen[0].Headers)
	}
	if !regexp.MustCompile(`^traderspost-go/\S+ contract/1.0$`).MatchString(seen[0].Headers["user-agent"]) {
		t.Fatalf("unexpected user agent %q", seen[0].Headers["user-agent"])
	}
	if !regexp.MustCompile(`^[0-9a-f-]{36}$`).MatchString(seen[1].Headers["idempotency-key"]) {
		t.Fatalf("want a generated key, got %q", seen[1].Headers["idempotency-key"])
	}
}

func TestPreviewEnableAnswersThePreviewOfTheDryRun(t *testing.T) {
	mock(t, "/__reset")

	preview, err := newClient(t).Strategies.PreviewEnable(context.Background(), "strat-1", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(preview.WouldChange) != 1 || preview.WouldChange[0].Id != "b80bb774-0288-4fda-81f2-01890375a60c" || preview.WouldChange[0].Name != "Momentum" {
		t.Fatalf("unexpected preview: %+v", preview)
	}

	seen := requests(t)
	if len(seen) != 1 || seen[0].Method != "POST" || seen[0].Path != "/v1/strategies/strat-1/enable" || seen[0].Query["dry_run"] != "true" {
		t.Fatalf("unexpected requests: %+v", seen)
	}
	if key := seen[0].Headers["idempotency-key"]; key != "" {
		t.Fatalf("a preview sends no Idempotency-Key, got %q", key)
	}
}

func TestListAllWalksEveryPageThroughTheCursor(t *testing.T) {
	mock(t, "/__reset")

	var names []string
	for strategy, err := range newClient(t).Strategies.ListAll(context.Background(), &traderspost.ListStrategiesParams{Limit: traderspost.Ptr(int32(1))}) {
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, strategy.Name)
	}
	if len(names) != 2 || names[0] != "Momentum" || names[1] != "Mean reversion" {
		t.Fatalf("want both pages, got %v", names)
	}

	seen := requests(t)
	if len(seen) != 2 || seen[0].Query["limit"] != "1" || seen[0].Query["cursor"] != "" || seen[1].Query["cursor"] != "page2" {
		t.Fatalf("want the first page, then the page the cursor names: %+v", seen)
	}
}

func TestEachErrorKindHasItsType(t *testing.T) {
	cases := []struct {
		id     string
		status int
		kind   traderspost.Kind
		is     func(error) bool
	}{
		{"000000000401", 401, traderspost.ErrAuthentication, traderspost.IsAuthentication},
		{"000000000402", 402, traderspost.ErrPaymentRequired, traderspost.IsPaymentRequired},
		{"000000000403", 403, traderspost.ErrPermission, traderspost.IsPermission},
		{"000000000404", 404, traderspost.ErrNotFound, traderspost.IsNotFound},
		{"000000000409", 409, traderspost.ErrConflict, traderspost.IsConflict},
		{"000000000422", 422, traderspost.ErrValidation, traderspost.IsValidation},
		{"000000000429", 429, traderspost.ErrRateLimit, traderspost.IsRateLimit},
		{"000000000500", 500, traderspost.ErrServer, traderspost.IsServer},
		{"000000000502", 502, traderspost.ErrServer, traderspost.IsServer},
		{"000000000503", 503, traderspost.ErrServer, traderspost.IsServer},
	}
	client := newClient(t)
	for _, c := range cases {
		mock(t, "/__reset")

		_, err := client.Strategies.Enable(context.Background(), "00000000-0000-0000-0000-"+c.id, nil)
		var apiErr *traderspost.Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("%d: want a *traderspost.Error, got %T: %v", c.status, err, err)
		}
		if apiErr.StatusCode != c.status || !errors.Is(err, c.kind) || !c.is(err) || apiErr.RequestID != "req-"+c.id[9:] || apiErr.Problem == nil || apiErr.Message == "" {
			t.Fatalf("%d: unexpected error %+v", c.status, apiErr)
		}
		if c.status == 422 {
			fields := apiErr.FieldErrors()
			if len(fields) != 1 || fields[0].Field != "quantity" {
				t.Fatalf("422: want the field of the problem, got %+v", fields)
			}
		}
		if c.status == 502 && (apiErr.Retryable() || !apiErr.OutcomeUnknown()) {
			t.Fatalf("502: a write after a bare 502 may have been applied: retryable %v, outcome unknown %v", apiErr.Retryable(), apiErr.OutcomeUnknown())
		}
		if c.status == 429 && apiErr.RetryAfter != time.Second {
			t.Fatalf("429: want a Retry-After of 1s, got %s", apiErr.RetryAfter)
		}
		if len(requests(t)) != 1 {
			t.Fatalf("%d: want one request without retries", c.status)
		}
	}
}

func TestAServerErrorIsNotRepeatedAndNamesTheKeyItWasSentWith(t *testing.T) {
	mock(t, "/__reset")

	_, err := newClient(t).Strategies.Enable(context.Background(), "00000000-0000-0000-0000-000000000503", nil)
	var apiErr *traderspost.Error
	if !traderspost.IsServer(err) || !errors.As(err, &apiErr) || apiErr.IdempotencyKey == "" {
		t.Fatalf("want a server error that names its key, got %v", err)
	}
	seen := requests(t)
	if len(seen) != 1 || seen[0].Headers["idempotency-key"] != apiErr.IdempotencyKey {
		t.Fatalf("want one request with the key of the error, got %+v", seen)
	}
}

func TestACallerRepeatsAFlakyWriteWithTheSameKeyAfterWaitingForRetryAfter(t *testing.T) {
	for _, id := range []string{"00000000f503", "00000000f429"} {
		mock(t, "/__reset")
		client := newClient(t)

		_, err := client.Strategies.Enable(context.Background(), "00000000-0000-0000-0000-"+id, nil)
		var apiErr *traderspost.Error
		if !errors.As(err, &apiErr) || !apiErr.Retryable() {
			t.Fatalf("%s: want a retryable error, got %v", id, err)
		}
		result, err := client.Strategies.Enable(context.Background(), "00000000-0000-0000-0000-"+id, &traderspost.EnableStrategyParams{IdempotencyKey: &apiErr.IdempotencyKey})
		if err != nil || !result.Enabled {
			t.Fatalf("%s: %v %+v", id, err, result)
		}
		seen := requests(t)
		if len(seen) != 2 || seen[0].Headers["idempotency-key"] == "" || seen[0].Headers["idempotency-key"] != seen[1].Headers["idempotency-key"] {
			t.Fatalf("%s: want 2 requests with the same key, got %+v", id, seen)
		}
	}
}

func TestTheInjectedHTTPClientIsUsed(t *testing.T) {
	var used atomic.Int32
	counting := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
		used.Add(1)
		return http.DefaultTransport.RoundTrip(request)
	})}

	if _, err := newClient(t, traderspost.WithHTTPClient(counting)).Account.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if used.Load() != 1 {
		t.Fatalf("want the transport of the given client used once, got %d", used.Load())
	}
}

func TestAnAnswerOfALaterVersionOfTheAPIIsStillRead(t *testing.T) {
	later := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
		request = request.Clone(request.Context())
		query := request.URL.Query()
		query.Set("forward_compat", "1")
		request.URL.RawQuery = query.Encode()
		return http.DefaultTransport.RoundTrip(request)
	})}

	account, err := newClient(t, traderspost.WithHTTPClient(later)).Account.Get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if account.Name != "Wage Capital" {
		t.Fatalf("unexpected account: %+v", account)
	}
}

// AccountReader is what the code under test needs of the client: a test passes a fake of it, and the program passes
// client.Account.
type AccountReader interface {
	Get(ctx context.Context, opts ...traderspost.CallOption) (*traderspost.AccountDetails, error)
}

func accountName(ctx context.Context, accounts AccountReader) (string, error) {
	account, err := accounts.Get(ctx)
	if err != nil {
		return "", err
	}
	return account.Name, nil
}

type fakeAccounts struct{}

func (fakeAccounts) Get(context.Context, ...traderspost.CallOption) (*traderspost.AccountDetails, error) {
	return &traderspost.AccountDetails{Name: "Fake"}, nil
}

func TestCodeThatTakesAnInterfaceIsTestedWithoutTheNetwork(t *testing.T) {
	name, err := accountName(context.Background(), fakeAccounts{})
	if err != nil || name != "Fake" {
		t.Fatalf("unexpected %q %v", name, err)
	}

	// The group of a real client is what the program passes.
	var _ AccountReader = (&traderspost.Client{}).Account
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

func TestAWriteAnsweredIdempotencyInProgressHasAnUnknownOutcomeAndNamesItsKey(t *testing.T) {
	mock(t, "/__reset")
	client := newClient(t)
	ctx := context.Background()
	id := func(suffix string) string { return "00000000-0000-0000-0000-" + suffix }
	keyed := &traderspost.EnableStrategyParams{IdempotencyKey: traderspost.Ptr("key-123")}
	var apiErr *traderspost.Error

	for _, suffix := range []string{"00000000a409", "00000000b409"} {
		_, err := client.Strategies.Enable(ctx, id(suffix), keyed)
		if !errors.As(err, &apiErr) || apiErr.Code != "idempotency_in_progress" {
			t.Fatalf("%s: want idempotency_in_progress, got %v", suffix, err)
		}
		if !apiErr.OutcomeUnknown() || apiErr.Retryable() || apiErr.IdempotencyKey != "key-123" {
			t.Fatalf("%s: unknown %v, retryable %v, key %q", suffix, apiErr.OutcomeUnknown(), apiErr.Retryable(), apiErr.IdempotencyKey)
		}
	}

	_, preview := client.Strategies.PreviewEnable(ctx, id("00000000a409"), nil)
	_, read := client.Strategies.Get(ctx, id("00000000a409"))
	_, conflict := client.Strategies.Enable(ctx, id("000000000409"), nil)
	for name, err := range map[string]error{"preview": preview, "read": read, "another conflict": conflict} {
		if !errors.As(err, &apiErr) || apiErr.StatusCode != 409 || apiErr.OutcomeUnknown() {
			t.Fatalf("%s: want a 409 of known outcome, got %v", name, err)
		}
	}
}
