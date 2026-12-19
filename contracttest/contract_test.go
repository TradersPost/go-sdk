// Contract tests: the generated client against the mock of the TradersPost API in contract/server.js. They check what the
// generated code puts on the wire and how it reads the answers. They skip unless CONTRACT_BASE_URL is set (CI sets it).
package contracttest_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"testing"

	generated "github.com/TradersPost/go-sdk/generated"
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

func client(base string) *generated.APIClient {
	cfg := generated.NewConfiguration()
	cfg.Servers = generated.ServerConfigurations{{URL: base}}
	return generated.NewAPIClient(cfg)
}

func mock(t *testing.T, base, path string) []byte {
	t.Helper()
	response, err := http.Get(base + path)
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

func TestAccountGetWithTheRightTokenParsesTheAccount(t *testing.T) {
	base := baseURL(t)
	ctx := context.WithValue(context.Background(), generated.ContextAccessToken, token)

	account, _, err := client(base).AccountAPI.AccountGet(ctx).Execute()
	if err != nil {
		t.Fatal(err)
	}
	if account.Id != "9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26" || account.Name != "Wage Capital" || !account.IsActive || account.Timezone != "America/New_York" {
		t.Fatalf("unexpected account: %+v", account)
	}
}

func TestAccountGetWithAWrongTokenRaisesTheTypedUnauthorizedError(t *testing.T) {
	base := baseURL(t)
	ctx := context.WithValue(context.Background(), generated.ContextAccessToken, "wrong-token")

	_, response, err := client(base).AccountAPI.AccountGet(ctx).Execute()
	var apiErr *generated.GenericOpenAPIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("want a *GenericOpenAPIError, got %T: %v", err, err)
	}
	if response.StatusCode != 401 {
		t.Fatalf("want status 401, got %d", response.StatusCode)
	}
	problem, ok := apiErr.Model().(generated.Problem)
	if !ok {
		t.Fatalf("want a generated Problem model, got %T", apiErr.Model())
	}
	if problem.Code != "invalid_token" || problem.Status != 401 {
		t.Fatalf("unexpected problem: %+v", problem)
	}
}

func TestStrategiesEnableSendsTheIdempotencyKeyAndParsesTheOutcome(t *testing.T) {
	base := baseURL(t)
	mock(t, base, "/__reset")
	ctx := context.WithValue(context.Background(), generated.ContextAccessToken, token)

	outcome, _, err := client(base).StrategiesAPI.StrategiesEnable(ctx, "strat-1").IdempotencyKey("key-123").Execute()
	if err != nil {
		t.Fatal(err)
	}
	written := outcome.StrategiesEnableWritten
	if written == nil || written.DryRun || !written.Result.Enabled || !written.Result.Changed {
		t.Fatalf("unexpected outcome: %+v", outcome)
	}

	var seen []recorded
	if err := json.Unmarshal(mock(t, base, "/__requests"), &seen); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 {
		t.Fatalf("want exactly one request, got %d: %+v", len(seen), seen)
	}
	if seen[0].Method != "POST" || seen[0].Path != "/v1/strategies/strat-1/enable" {
		t.Fatalf("unexpected request: %+v", seen[0])
	}
	if seen[0].Headers["idempotency-key"] != "key-123" || seen[0].Headers["authorization"] != "Bearer "+token {
		t.Fatalf("unexpected headers: %+v", seen[0].Headers)
	}
}

func TestStrategiesEnableWithDryRunPicksThePreviewedBranch(t *testing.T) {
	base := baseURL(t)
	mock(t, base, "/__reset")
	ctx := context.WithValue(context.Background(), generated.ContextAccessToken, token)

	outcome, _, err := client(base).StrategiesAPI.StrategiesEnable(ctx, "strat-1").DryRun(true).Execute()
	if err != nil {
		t.Fatal(err)
	}
	previewed := outcome.StrategiesEnablePreviewed
	if previewed == nil || outcome.StrategiesEnableWritten != nil {
		t.Fatalf("want only the Previewed branch, got %+v", outcome)
	}
	if !previewed.DryRun || previewed.Result.Get() != nil {
		t.Fatalf("want dry_run true and a null result, got %+v", previewed)
	}
	changes := previewed.Preview.WouldChange
	if len(changes) != 1 || changes[0].Id != "b80bb774-0288-4fda-81f2-01890375a60c" || changes[0].Name != "Momentum" {
		t.Fatalf("unexpected preview: %+v", previewed.Preview)
	}

	var seen []recorded
	if err := json.Unmarshal(mock(t, base, "/__requests"), &seen); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 || seen[0].Method != "POST" || seen[0].Path != "/v1/strategies/strat-1/enable" || seen[0].Query["dry_run"] != "true" {
		t.Fatalf("unexpected requests: %+v", seen)
	}
}
