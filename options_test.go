package traderspost

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestWithoutATokenNewClientFails(t *testing.T) {
	t.Setenv(TokenEnvironmentVariable, "")

	client, err := NewClient()
	if client != nil || !errors.Is(err, ErrMissingToken) {
		t.Fatalf("want ErrMissingToken, got %v %v", client, err)
	}
	if _, err := NewClient(WithToken("   ")); !errors.Is(err, ErrMissingToken) {
		t.Fatalf("a blank token is no token: %v", err)
	}
}

func TestTheTokenIsReadFromTheEnvironmentAndTheOptionWins(t *testing.T) {
	t.Setenv(TokenEnvironmentVariable, "from-env")
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)}, optionFunc(func(s *settings) { s.token, s.tokenSet = "", false }))
	if _, err := client.Account.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := recorder.seen()[0].Header.Get("Authorization"); got != "Bearer from-env" {
		t.Fatalf("want the token of the environment, got %q", got)
	}

	client, recorder = newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)})
	if _, err := client.Account.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := recorder.seen()[0].Header.Get("Authorization"); got != "Bearer secret-token" {
		t.Fatalf("want the token of the option, got %q", got)
	}
}

func TestOptionsThatCannotWorkAreRefused(t *testing.T) {
	for name, option := range map[string]Option{
		"timeout": WithTimeout(-1),
		"url":     WithBaseURL(" "),
	} {
		if _, err := NewClient(WithToken("t"), option); err == nil || !strings.Contains(err.Error(), "traderspost:") {
			t.Errorf("%s: want an error, got %v", name, err)
		}
	}
}

func TestATrailingSlashOfTheBaseURLIsIgnored(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)})
	if _, err := client.Account.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if recorder.seen()[0].Path != "/v1/account" {
		t.Fatalf("unexpected path %q", recorder.seen()[0].Path)
	}
}

func TestAnEmptyTokenGivenOnPurposeIsNotReplacedByTheEnvironment(t *testing.T) {
	t.Setenv(TokenEnvironmentVariable, "from-env")

	if _, err := NewClient(WithToken("")); !errors.Is(err, ErrMissingToken) {
		t.Fatalf("want ErrMissingToken, got %v", err)
	}
}

func TestTheBaseURLIsNeverReadFromTheEnvironment(t *testing.T) {
	recorder := &recorder{script: []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)}}
	server := httptest.NewServer(recorder)
	t.Cleanup(server.Close)
	t.Setenv("TRADERSPOST_BASE_URL", server.URL)

	client, err := NewClient(WithToken("t"), WithHTTPClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "api.traderspost.io" {
			t.Errorf("the request went to %s: the environment must not change the server", r.URL.Host)
		}
		return nil, errors.New("stopped before the network")
	})}))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = client.Account.Get(context.Background())
	if len(recorder.seen()) != 0 {
		t.Fatal("the server of TRADERSPOST_BASE_URL was called")
	}
}

func TestTheUserAgentNamesTheVersion(t *testing.T) {
	client, recorder := newTestClient(t, []func(http.ResponseWriter, *http.Request){answer(200, accountJSON)})
	if _, err := client.Account.Get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := recorder.seen()[0].Header.Get("User-Agent"); got != "traderspost-go/"+Version {
		t.Fatalf("unexpected User-Agent %q", got)
	}
}

func TestTheDefaultTransportReusesConnectionsUnderConcurrency(t *testing.T) {
	transport, ok := defaultTransport().(*http.Transport)
	if !ok {
		t.Fatal("the default transport is not an *http.Transport")
	}
	if transport.MaxIdleConnsPerHost != idleConnectionsPerHost {
		t.Fatalf("MaxIdleConnsPerHost = %d, want %d", transport.MaxIdleConnsPerHost, idleConnectionsPerHost)
	}
	if http.DefaultTransport.(*http.Transport).MaxIdleConnsPerHost == idleConnectionsPerHost {
		t.Fatal("the process-wide default transport was changed")
	}
}
