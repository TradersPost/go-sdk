package traderspost

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
)

const (
	// DefaultBaseURL is the TradersPost API.
	DefaultBaseURL = "https://api.traderspost.io"
	// DefaultTimeout is how long one request may take, from sending it to reading the whole answer.
	DefaultTimeout = 30 * time.Second
	// Version is the version of this SDK, as in the User-Agent.
	Version = "0.4.0"
	// TokenEnvironmentVariable is the variable NewClient reads the token from when WithToken is not used.
	TokenEnvironmentVariable = "TRADERSPOST_TOKEN"
	// BaseURLEnvironmentVariable is the variable NewClientFromEnv reads the API address from. NewClient never reads it.
	BaseURLEnvironmentVariable = "TRADERSPOST_BASE_URL"
	// GatewayURLEnvironmentVariable is the variable NewClientFromEnv reads the stream gateway address from. NewClient never reads it.
	GatewayURLEnvironmentVariable = "TRADERSPOST_GATEWAY_URL"
)

// ErrMissingToken is what NewClient answers when no token was given and TRADERSPOST_TOKEN is not set (or empty).
var ErrMissingToken = errors.New("traderspost: no API token: use WithToken or set the " + TokenEnvironmentVariable + " environment variable")

// configurationError is an Error of kind ErrConfiguration: the client cannot be made. cause is kept (errors.Is(err, ErrMissingToken)).
func configurationError(message string, cause error) *Error {
	return &Error{kind: ErrConfiguration, Message: message, cause: cause}
}

// Option changes how NewClient builds the client. WithTimeout is also a CallOption.
type Option interface {
	apply(*settings)
}

type optionFunc func(*settings)

func (f optionFunc) apply(s *settings) { f(s) }

type settings struct {
	token      string
	tokenSet   bool
	provider   TokenProvider
	provided   bool
	baseURL    string
	baseURLSet bool
	httpClient *http.Client
	timeout    time.Duration
	userAgent  string
	gatewayURL string
	caBundle   string
	// deadline replaces context.WithTimeout for the request timeout: only a test sets it.
	deadline func(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc)
}

// WithToken authenticates with a personal API token or an OAuth access token. Without the option NewClient reads TRADERSPOST_TOKEN; an
// empty token given on purpose is an error (ErrMissingToken), never a fallback.
func WithToken(token string) Option {
	return optionFunc(func(s *settings) { s.token, s.tokenSet = token, true })
}

// TokenProvider returns the access token to send now: of an OAuth TokenSet your application keeps and refreshes, for example.
type TokenProvider func(ctx context.Context) (string, error)

// WithTokenProvider authenticates with a token that changes while the client lives, in place of WithToken: give exactly one of the
// two (with a provider TRADERSPOST_TOKEN is not read). The client calls provider before every REST request and before every streaming
// session it creates (a stream's first connection, a renewal, a reconnect). It keeps no value and refreshes nothing: that is the
// provider's work, which must be safe to call from several goroutines.
//
// A provider that fails, or returns an empty token, fails that call with ErrConfiguration before anything is sent (errors.Is and
// errors.As find the provider's error), so a write is not OutcomeUnknown. During a stream's reconnect or renewal the stream tries again
// after its back-off.
func WithTokenProvider(provider TokenProvider) Option {
	return optionFunc(func(s *settings) { s.provider, s.provided = provider, true })
}

// providerPlaceholder stands for the token of a provider in the requests the generated code builds: the transport puts the token in
// its place. A redirect to another host drops the Authorization header, placeholder and all, so no token follows it.
const providerPlaceholder = "traderspost-token-provider"

// WithBaseURL sends the requests to another server than DefaultBaseURL (a mock, a proxy). The client reads no environment
// variable for the address, so that a stray one cannot send a real token to another server: only this option changes it.
func WithBaseURL(baseURL string) Option {
	return optionFunc(func(s *settings) { s.baseURL, s.baseURLSet = baseURL, true })
}

// WithHTTPClient sends the requests with the given client: its transport, proxy, cookie jar and redirect policy are kept, and the
// client adds its timeout and the Idempotency-Key of writes on top of the transport (the given client is not changed). The client never
// retries a call. In a test, pass an http.Client whose Transport is an http.RoundTripper that answers from memory.
func WithHTTPClient(httpClient *http.Client) Option {
	return optionFunc(func(s *settings) { s.httpClient = httpClient })
}

// WithGatewayURL connects the streams of the client (client.Streaming) to this gateway instead of the host the session names:
// `wss://relay.internal:8443`. See WithStreamGatewayURL, which wins for one stream. NewClient reads no environment variable for it.
func WithGatewayURL(gatewayURL string) Option {
	return optionFunc(func(s *settings) { s.gatewayURL = strings.TrimSpace(gatewayURL) })
}

// WithCABundle trusts the certificate authorities of the PEM file at path, besides the ones of the system, for the REST calls and
// for the sockets of the streams made from client.Streaming: for a development stack that has its own CA. It needs the transport of the client
// (WithHTTPClient, else the default one) to be an *http.Transport, which it copies; with another transport, trust the CA in that
// transport yourself and give the same client to WithStreamHTTPClient. Go reads SSL_CERT_FILE on Linux only, so nothing relies on it. A
// file that cannot be read or holds no certificate makes NewClient fail with ErrConfiguration.
func WithCABundle(path string) Option {
	return optionFunc(func(s *settings) { s.caBundle = path })
}

// WithTimeout sets how long one request may take, from sending it to reading the whole answer (DefaultTimeout). Zero
// means no timeout of the client: the context of the call is then the only limit. Given to NewClient it is the default of the
// client; given as the last argument of a call it is the deadline of that call (headers and body) and overrides the default.
func WithTimeout(timeout time.Duration) TimeoutOption {
	return timeoutOption(timeout)
}

// TimeoutOption is what WithTimeout makes: an Option of NewClient and a CallOption of a call.
type TimeoutOption interface {
	Option
	CallOption
}

// WithUserAgentSuffix adds the name of your application to the User-Agent of every request ("traderspost-go/<version> my-bot/2.0").
func WithUserAgentSuffix(suffix string) Option {
	return optionFunc(func(s *settings) { s.userAgent = strings.TrimSpace(suffix) })
}

// NewClient is a client for the TradersPost API. It is safe for concurrent use and meant to be made once and shared.
//
// It fails when there is no token (ErrMissingToken) or an option has a value that cannot work.
func NewClient(options ...Option) (*Client, error) {
	s := settings{baseURL: DefaultBaseURL, timeout: DefaultTimeout}
	for _, option := range options {
		option.apply(&s)
	}

	token := strings.TrimSpace(s.token)
	if s.provided {
		if s.tokenSet || s.provider == nil {
			return nil, configurationError("give either WithToken or WithTokenProvider (a function that is not nil), not both", nil)
		}
		token = providerPlaceholder
	}
	if token == "" && !s.tokenSet {
		token = strings.TrimSpace(os.Getenv(TokenEnvironmentVariable))
	}
	if token == "" {
		return nil, configurationError(ErrMissingToken.Error(), ErrMissingToken)
	}
	if !s.provided {
		// A fixed token is a provider of itself: no group of the client holds it, so printing one never shows it.
		fixed := token
		s.provider, token = func(context.Context) (string, error) { return fixed, nil }, providerPlaceholder
	}
	if s.timeout < 0 {
		return nil, configurationError(fmt.Sprintf("WithTimeout(%s): the timeout cannot be negative", s.timeout), nil)
	}
	baseURL := strings.TrimRight(strings.TrimSpace(s.baseURL), "/")
	if baseURL == "" {
		return nil, configurationError("WithBaseURL: the base URL is empty", nil)
	}

	httpClient := http.Client{}
	if s.httpClient != nil {
		httpClient = *s.httpClient
	}
	base := httpClient.Transport
	if base == nil {
		base = defaultTransport()
	}
	var socket *http.Client
	if s.caBundle != "" {
		trusting, err := trustingTransport("WithCABundle", base, s.caBundle)
		if err != nil {
			return nil, err
		}
		base = trusting
		socket = &http.Client{Transport: trusting, Timeout: httpClient.Timeout}
	}
	httpClient.Transport = &transport{base: base, timeout: s.timeout, deadline: s.deadline, provider: s.provider}

	configuration := genNewConfiguration()
	configuration.UserAgent = "traderspost-go/" + Version
	configuration.Servers = genServerConfigurations{{URL: baseURL}}
	configuration.HTTPClient = &httpClient
	if s.userAgent != "" {
		configuration.UserAgent += " " + s.userAgent
	}

	client := newClient(genNewAPIClient(configuration), token)
	client.Streaming = &sharedStreaming{StreamingAPI: client.Streaming, gateway: s.gatewayURL, socket: socket}
	return client, nil
}

// NewClientFromEnv is NewClient for the development, the tests and the CI of your own application: besides TRADERSPOST_TOKEN (which
// NewClient reads too) it reads TRADERSPOST_BASE_URL and TRADERSPOST_GATEWAY_URL, and nothing else. An option you pass wins over its
// variable, and an empty variable is not set. An application of your customers uses NewClient, which talks to production and
// ignores both addresses, so that a stray variable cannot send a token to another server.
func NewClientFromEnv(options ...Option) (*Client, error) {
	var fromEnv []Option
	if value := strings.TrimSpace(os.Getenv(BaseURLEnvironmentVariable)); value != "" {
		fromEnv = append(fromEnv, WithBaseURL(value))
	}
	if value := strings.TrimSpace(os.Getenv(GatewayURLEnvironmentVariable)); value != "" {
		fromEnv = append(fromEnv, WithGatewayURL(value))
	}
	return NewClient(append(fromEnv, options...)...)
}

// trustingTransport is a copy of base that trusts the certificates of the PEM file besides the system's.
func trustingTransport(option string, base http.RoundTripper, path string) (*http.Transport, error) {
	original, ok := base.(*http.Transport)
	if !ok {
		return nil, configurationError(fmt.Sprintf("%s: the transport of the client is a %T, not an *http.Transport: trust the CA in it yourself", option, base), nil)
	}
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, configurationError(option+": "+err.Error(), err)
	}
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(pem) {
		return nil, configurationError(fmt.Sprintf("%s: %s holds no PEM certificate", option, path), nil)
	}
	trusting := original.Clone()
	if trusting.TLSClientConfig == nil {
		trusting.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	trusting.TLSClientConfig.RootCAs = pool
	return trusting, nil
}

// idleConnectionsPerHost keeps the connections of a busy client open: the standard library keeps two per host, so a
// hundred concurrent calls would otherwise open a new connection (and a new TLS handshake) for nearly every call.
const idleConnectionsPerHost = 100

// defaultTransport is the standard library's default transport with room to reuse connections under concurrency.
func defaultTransport() http.RoundTripper {
	standard, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return http.DefaultTransport
	}
	clone := standard.Clone()
	clone.MaxIdleConnsPerHost = idleConnectionsPerHost
	return clone
}
