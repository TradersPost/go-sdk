package traderspost

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	api "github.com/TradersPost/traderspost-go/internal/api"
)

const (
	// DefaultBaseURL is the TradersPost API.
	DefaultBaseURL = "https://api.traderspost.io"
	// DefaultTimeout is how long one attempt of a request may take, from sending it to reading the whole answer.
	DefaultTimeout = 30 * time.Second
	// DefaultMaxRetries is how many times a call is retried after the first attempt.
	DefaultMaxRetries = 2
	// Version is the version of this SDK, as in the User-Agent.
	Version = "0.1.0"
	// TokenEnvironmentVariable is the variable NewClient reads the token from when WithToken is not used.
	TokenEnvironmentVariable = "TRADERSPOST_TOKEN"
	// BaseURLEnvironmentVariable is the variable NewClient reads the base URL from when WithBaseURL is not used (a development or
	// staging server); unset, the client talks to DefaultBaseURL.
	BaseURLEnvironmentVariable = "TRADERSPOST_BASE_URL"
)

// ErrMissingToken is what NewClient answers when no token was given and TRADERSPOST_TOKEN is not set (or empty).
var ErrMissingToken = errors.New("traderspost: no API token: use WithToken or set the " + TokenEnvironmentVariable + " environment variable")

// Option changes how NewClient builds the client.
type Option func(*settings)

type settings struct {
	token         string
	tokenSet      bool
	baseURL       string
	baseURLSet    bool
	httpClient    *http.Client
	timeout       time.Duration
	maxRetries    int
	userAgent     string
	retryDelay    time.Duration
	setRetryDelay bool
}

// WithToken authenticates with a personal API token or an OAuth access token. Without the option NewClient reads TRADERSPOST_TOKEN; an
// empty token given on purpose is an error (ErrMissingToken), never a fallback.
func WithToken(token string) Option {
	return func(s *settings) { s.token, s.tokenSet = token, true }
}

// WithBaseURL sends the requests to another server than DefaultBaseURL (a mock, a proxy). Without the option NewClient reads
// TRADERSPOST_BASE_URL.
func WithBaseURL(baseURL string) Option {
	return func(s *settings) { s.baseURL, s.baseURLSet = baseURL, true }
}

// WithHTTPClient sends the requests with the given client: its transport, proxy, cookie jar and redirect policy are kept, and the
// client adds its retries and timeout on top of the transport (the given client is not changed). In a test, pass an
// http.Client whose Transport is an http.RoundTripper that answers from memory, and use WithMaxRetries(0).
func WithHTTPClient(httpClient *http.Client) Option {
	return func(s *settings) { s.httpClient = httpClient }
}

// WithTimeout sets how long one attempt of a request may take, from sending it to reading the whole answer (DefaultTimeout). Zero
// means no timeout of the client: the context of the call is then the only limit.
func WithTimeout(timeout time.Duration) Option {
	return func(s *settings) { s.timeout = timeout }
}

// WithMaxRetries sets how many times a call is retried after the first attempt (DefaultMaxRetries); zero turns retries off.
func WithMaxRetries(maxRetries int) Option {
	return func(s *settings) { s.maxRetries = maxRetries }
}

// WithUserAgentSuffix adds the name of your application to the User-Agent of every request ("traderspost-go/0.1.0 my-bot/2.0").
func WithUserAgentSuffix(suffix string) Option {
	return func(s *settings) { s.userAgent = strings.TrimSpace(suffix) }
}

// withRetryDelay is how tests make the wait before a retry short.
func withRetryDelay(delay time.Duration) Option {
	return func(s *settings) { s.retryDelay, s.setRetryDelay = delay, true }
}

// NewClient is a client for the TradersPost API. It is safe for concurrent use and meant to be made once and shared.
//
// It fails when there is no token (ErrMissingToken) or an option has a value that cannot work.
func NewClient(options ...Option) (*Client, error) {
	s := settings{baseURL: DefaultBaseURL, timeout: DefaultTimeout, maxRetries: DefaultMaxRetries}
	for _, option := range options {
		option(&s)
	}

	token := strings.TrimSpace(s.token)
	if token == "" && !s.tokenSet {
		token = strings.TrimSpace(os.Getenv(TokenEnvironmentVariable))
	}
	if token == "" {
		return nil, ErrMissingToken
	}
	if s.maxRetries < 0 {
		return nil, fmt.Errorf("traderspost: WithMaxRetries(%d): the number of retries cannot be negative", s.maxRetries)
	}
	if s.timeout < 0 {
		return nil, fmt.Errorf("traderspost: WithTimeout(%s): the timeout cannot be negative", s.timeout)
	}
	if s.baseURL == DefaultBaseURL && !s.baseURLSet {
		if fromEnvironment := strings.TrimSpace(os.Getenv(BaseURLEnvironmentVariable)); fromEnvironment != "" {
			s.baseURL = fromEnvironment
		}
	}
	baseURL := strings.TrimRight(strings.TrimSpace(s.baseURL), "/")
	if baseURL == "" {
		return nil, errors.New("traderspost: WithBaseURL: the base URL is empty")
	}

	httpClient := http.Client{}
	if s.httpClient != nil {
		httpClient = *s.httpClient
	}
	base := httpClient.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	transport := &retryTransport{base: base, maxRetries: s.maxRetries, timeout: s.timeout}
	if s.setRetryDelay {
		transport.delay = s.retryDelay
	}
	httpClient.Transport = transport

	configuration := api.NewConfiguration()
	configuration.UserAgent = "traderspost-go/" + Version
	configuration.Servers = api.ServerConfigurations{{URL: baseURL}}
	configuration.HTTPClient = &httpClient
	if s.userAgent != "" {
		configuration.UserAgent += " " + s.userAgent
	}

	return newClient(api.NewAPIClient(configuration), token), nil
}
