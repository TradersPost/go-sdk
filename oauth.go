package traderspost

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Scope is a permission an OAuth app asks for and a token carries.
type Scope string

// The scopes of the API. A token acts for one account and only within its scopes.
const (
	ScopeReadAccount       Scope = "read:account"
	ScopeReadTrading       Scope = "read:trading"
	ScopeWriteConfig       Scope = "write:config"
	ScopeWriteTradingPaper Scope = "write:trading:paper"
	ScopeWriteTradingLive  Scope = "write:trading:live"
	ScopeStreamMarket      Scope = "stream:market"
	ScopeStreamTrading     Scope = "stream:trading"
)

// DefaultAuthorizationURL is the sign-in page of the production API.
const DefaultAuthorizationURL = "https://app.traderspost.io/oauth/authorize"

// DefaultScopes are the scopes to ask for when the app has no reason to ask for more: everything except trading with real money, which an
// app asks for on purpose with ScopeWriteTradingLive.
func DefaultScopes() []Scope {
	return []Scope{ScopeReadAccount, ScopeReadTrading, ScopeWriteConfig, ScopeWriteTradingPaper, ScopeStreamMarket, ScopeStreamTrading}
}

func joinScopes(scopes []Scope) string {
	names := make([]string, len(scopes))
	for i, scope := range scopes {
		names[i] = string(scope)
	}
	return strings.Join(names, " ")
}

func splitScopes(list string) []Scope {
	fields := strings.Fields(list)
	scopes := make([]Scope, len(fields))
	for i, field := range fields {
		scopes[i] = Scope(field)
	}
	return scopes
}

// The codes of an OAuthError that the client itself finds (the server's codes are the ones of RFC 6749: invalid_grant, invalid_client, ...).
const (
	// OAuthStateMismatch is a redirect whose state is not the one of the authorization request: it belongs to another sign-in, so its code is not used.
	OAuthStateMismatch = "state_mismatch"
	// OAuthIssuerMismatch is a redirect from another authorization server than the one asked (RFC 9207), or with no issuer.
	OAuthIssuerMismatch = "issuer_mismatch"
	// OAuthMissingCode is a redirect that carries neither a code nor an error.
	OAuthMissingCode = "missing_code"
	// OAuthBadResponse is an answer of an OAuth endpoint that is not the JSON the standard describes.
	OAuthBadResponse = "bad_response"
)

// OAuthError is what the OAuth helpers answer when an endpoint refuses the request (RFC 6749 section 5.2: Code is `invalid_grant`,
// `invalid_client`, `invalid_scope`, `invalid_target`, `temporarily_unavailable`, ...), when the person refused the approval (`access_denied`
// on the redirect), or when the redirect is not the answer to this request (OAuthStateMismatch, OAuthIssuerMismatch). Use errors.As to get
// it. A failure to reach the server is not one: it is the error of the transport.
type OAuthError struct {
	// Code is the `error` of the answer.
	Code string
	// Description is the `error_description`, for a person to read.
	Description string
	// Status is the HTTP status of the answer, 0 for an error found on a redirect.
	Status int
	// RetryAfter is how long the server asked to wait (the 429 of the token endpoint), 0 when it did not say.
	RetryAfter time.Duration
	// Challenge is the WWW-Authenticate header of the answer, which names the scheme a client must authenticate with.
	Challenge string
}

// Error implements error.
func (e *OAuthError) Error() string {
	message := "traderspost: oauth " + e.Code
	if e.Description != "" {
		message += ": " + e.Description
	}
	if e.Status != 0 {
		message += fmt.Sprintf(" (HTTP %d)", e.Status)
	}
	return message
}

// ClientAuthMethod is how a confidential app proves itself at the token endpoint.
type ClientAuthMethod string

const (
	// ClientAuthNone is a public app: it sends only its client id and relies on PKCE.
	ClientAuthNone ClientAuthMethod = "none"
	// ClientAuthClientSecretPost sends client_id and client_secret in the body of the token request.
	ClientAuthClientSecretPost ClientAuthMethod = "client_secret_post"
	// ClientAuthClientSecretBasic sends them as HTTP Basic: the form-encoded id and secret, joined by a colon, in Base64.
	ClientAuthClientSecretBasic ClientAuthMethod = "client_secret_basic"
)

// OAuthConfig is the app and the server the OAuth helpers talk for.
type OAuthConfig struct {
	// BaseURL is the API address (DefaultBaseURL when empty). The token and registration endpoints are found under it unless named below.
	BaseURL string
	// ClientID is the app: a registered id, or the https address of its client metadata document.
	ClientID string
	// ClientSecret is the secret of a confidential app, empty for a public one. Keep it out of source control.
	ClientSecret string `json:"-"`
	// ClientAuth says how the secret is sent. The default is ClientAuthClientSecretPost when there is a secret, else ClientAuthNone.
	ClientAuth ClientAuthMethod
	// HTTPClient sends the requests (its transport, proxy and timeout are kept). The default has the timeout of the API client. It follows
	// no redirect: a token request is never repeated at another address, since it carries a secret. A Timeout of zero becomes the timeout
	// of the API client and one over an hour (maxOAuthTimeout) is cut to an hour; a negative one makes NewOAuth fail. NewOAuth takes a copy:
	// changing the client afterwards changes nothing.
	HTTPClient *http.Client `json:"-"`
	// CABundle is the path of a PEM file of certificate authorities to trust besides the system's, as WithCABundle of the client. With an
	// HTTPClient, its Transport must be an *http.Transport (or nil), which is copied.
	CABundle string
	// AuthorizationEndpoint, TokenEndpoint and RegistrationEndpoint override the addresses derived from BaseURL; WithMetadata sets them from
	// what the server said about itself.
	AuthorizationEndpoint string
	TokenEndpoint         string
	RegistrationEndpoint  string
}

// String shows the app and where it signs in, never the secret: a configuration is easily printed or logged by accident.
func (c OAuthConfig) String() string {
	secret := ""
	if c.ClientSecret != "" {
		secret = " (with a secret)"
	}

	return "traderspost.OAuthConfig{" + c.BaseURL + ", client " + c.ClientID + secret + "}"
}

// GoString is String for %#v.
func (c OAuthConfig) GoString() string { return c.String() }

// WithMetadata returns the configuration with the endpoints the server announced (see OAuth.Discover). An endpoint the server left out
// keeps the value the configuration already has: what you named explicitly is never blanked by a description that lacks it.
func (c OAuthConfig) WithMetadata(m *OAuthMetadata) OAuthConfig {
	if m == nil {
		return c
	}
	c.AuthorizationEndpoint = firstNonEmpty(m.AuthorizationEndpoint, c.AuthorizationEndpoint)
	c.TokenEndpoint = firstNonEmpty(m.TokenEndpoint, c.TokenEndpoint)
	c.RegistrationEndpoint = firstNonEmpty(m.RegistrationEndpoint, c.RegistrationEndpoint)
	return c
}

// OAuth is the sign-in of an app that acts for other people: it builds the authorization request, reads the redirect, trades the code for
// tokens and renews them. It needs no token and no Client: pass the access token it returns to WithToken. It is safe for concurrent use.
type OAuth struct {
	config OAuthConfig
	// client is made once, by NewOAuth: one transport, so the connections to the server are kept and reused between calls.
	client *http.Client
}

// String is the text of its configuration, which never shows the secret. It is on the value too, so printing *oauth is as safe.
func (o OAuth) String() string { return "traderspost.OAuth{" + o.config.String() + "}" }

// GoString is String for %#v.
func (o OAuth) GoString() string { return o.String() }

// maxOAuthTimeout is the longest an OAuth request may take: a longer timeout of the HTTP client is cut to it.
const maxOAuthTimeout = time.Hour

// addressProblem is what is wrong with the form of an address, "" when nothing is: a space, control character or backslash (which the
// parsers of an address and the ones of a transport read differently), user information, a missing host. It never repeats the address,
// which may carry a password.
func addressProblem(address string) string {
	for i := 0; i < len(address); i++ {
		if c := address[i]; c <= 0x20 || c == 0x7f || c == '\\' {
			return "has a space, a control character or a backslash"
		}
	}
	parsed, err := url.Parse(address)
	switch {
	case err != nil:
		return "is not an address"
	case parsed.User != nil || strings.Contains(parsed.Host, "@"):
		return "has user information (user:password@)"
	case parsed.Host == "" || parsed.Hostname() == "":
		return "has no host"
	}
	return ""
}

// checkSecureAddress accepts an https address, and an http one only for the machine you are on (localhost, 127.0.0.1, [::1]).
func checkSecureAddress(address string) error {
	if problem := addressProblem(address); problem != "" {
		return errors.New(problem)
	}
	parsed, _ := url.Parse(address)
	host := strings.ToLower(parsed.Hostname())
	switch {
	case parsed.Scheme == "https":
		return nil
	case parsed.Scheme == "http" && isLoopbackHost(host):
		return nil
	}
	return errors.New("is not https")
}

// isLoopbackHost is true for the hosts of the machine you are on, the ones plain http is allowed for.
func isLoopbackHost(host string) bool {
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

// NewOAuth makes the helpers for an app. It fails with ErrConfiguration for a base URL, sign-in page or endpoint that is not an https address
// (http is allowed for localhost, 127.0.0.1 and [::1]) or has user information, a space, a control character or a backslash, for a
// negative HTTPClient timeout, or for a secret method without a secret. The base URL is used without its trailing slash; that is also
// the issuer Discover expects. It builds the HTTP client once, so the connections are reused.
func NewOAuth(config OAuthConfig) (*OAuth, error) {
	if config.BaseURL == "" {
		config.BaseURL = DefaultBaseURL
	}
	config.BaseURL = strings.TrimRight(config.BaseURL, "/")
	for _, address := range []struct{ name, value string }{
		{"base URL", config.BaseURL},
		{"authorization endpoint", config.AuthorizationEndpoint},
		{"token endpoint", config.TokenEndpoint},
		{"registration endpoint", config.RegistrationEndpoint},
	} {
		if address.value == "" && address.name != "base URL" {
			continue
		}
		if err := checkSecureAddress(address.value); err != nil {
			return nil, configurationError("the "+address.name+" of the OAuth helpers must be an https address with no user information (http only for localhost, 127.0.0.1 and [::1]): it "+err.Error(), nil)
		}
	}
	// Paths are added to the base URL, and it is the issuer: a query or a fragment would swallow them.
	if strings.ContainsAny(config.BaseURL, "?#") {
		return nil, configurationError("the base URL of the OAuth helpers must not have a query or a fragment", nil)
	}
	if config.ClientAuth == "" {
		config.ClientAuth = ClientAuthNone
		if config.ClientSecret != "" {
			config.ClientAuth = ClientAuthClientSecretPost
		}
	}
	switch config.ClientAuth {
	case ClientAuthNone:
	case ClientAuthClientSecretPost, ClientAuthClientSecretBasic:
		if config.ClientSecret == "" {
			return nil, configurationError("the client authentication method "+string(config.ClientAuth)+" needs a client secret", nil)
		}
	default:
		return nil, configurationError("unknown client authentication method "+string(config.ClientAuth), nil)
	}
	client := http.Client{Transport: defaultTransport(), Timeout: DefaultTimeout}
	if config.HTTPClient != nil {
		if config.HTTPClient.Timeout < 0 {
			return nil, configurationError(fmt.Sprintf("the timeout of the OAuth HTTP client is %s: it cannot be negative", config.HTTPClient.Timeout), nil)
		}
		client = *config.HTTPClient
		if client.Timeout == 0 {
			client.Timeout = DefaultTimeout
		}
	}
	if config.CABundle != "" {
		base := client.Transport
		if base == nil {
			base = defaultTransport()
		}
		trusting, err := trustingTransport("CABundle", base, config.CABundle)
		if err != nil {
			return nil, err
		}
		client.Transport = trusting
	}
	client.Timeout = min(client.Timeout, maxOAuthTimeout)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &OAuth{config: config, client: &client}, nil
}

// OAuthMetadata is what the authorization server says about itself (RFC 8414).
type OAuthMetadata struct {
	Issuer                                     string   `json:"issuer"`
	AuthorizationEndpoint                      string   `json:"authorization_endpoint"`
	TokenEndpoint                              string   `json:"token_endpoint"`
	RegistrationEndpoint                       string   `json:"registration_endpoint"`
	ScopesSupported                            []Scope  `json:"scopes_supported"`
	ResponseTypesSupported                     []string `json:"response_types_supported"`
	GrantTypesSupported                        []string `json:"grant_types_supported"`
	CodeChallengeMethodsSupported              []string `json:"code_challenge_methods_supported"`
	TokenEndpointAuthMethodsSupported          []string `json:"token_endpoint_auth_methods_supported"`
	AuthorizationResponseIssParameterSupported bool     `json:"authorization_response_iss_parameter_supported"`
	ClientIDMetadataDocumentSupported          bool     `json:"client_id_metadata_document_supported"`
}

// UnmarshalJSON reads what the server said leniently: a field of an unexpected type is left empty, so a strange secondary field never fails
// the whole description. The answer must be a JSON object.
func (m *OAuthMetadata) UnmarshalJSON(data []byte) error {
	fields, err := rawObject(data)
	if err != nil {
		return err
	}
	*m = OAuthMetadata{
		Issuer:                                     rawStringOf(fields["issuer"]),
		AuthorizationEndpoint:                      rawStringOf(fields["authorization_endpoint"]),
		TokenEndpoint:                              rawStringOf(fields["token_endpoint"]),
		RegistrationEndpoint:                       rawStringOf(fields["registration_endpoint"]),
		ScopesSupported:                            scopesOf(rawStringsOf(fields["scopes_supported"])),
		ResponseTypesSupported:                     rawStringsOf(fields["response_types_supported"]),
		GrantTypesSupported:                        rawStringsOf(fields["grant_types_supported"]),
		CodeChallengeMethodsSupported:              rawStringsOf(fields["code_challenge_methods_supported"]),
		TokenEndpointAuthMethodsSupported:          rawStringsOf(fields["token_endpoint_auth_methods_supported"]),
		AuthorizationResponseIssParameterSupported: rawBoolOf(fields["authorization_response_iss_parameter_supported"]),
		ClientIDMetadataDocumentSupported:          rawBoolOf(fields["client_id_metadata_document_supported"]),
	}
	return nil
}

// ProtectedResourceMetadata is what the API says about itself as a resource (RFC 9728): which authorization servers issue its tokens.
type ProtectedResourceMetadata struct {
	Resource               string   `json:"resource"`
	AuthorizationServers   []string `json:"authorization_servers"`
	ScopesSupported        []Scope  `json:"scopes_supported"`
	BearerMethodsSupported []string `json:"bearer_methods_supported"`
}

// UnmarshalJSON reads the description leniently, as OAuthMetadata does.
func (m *ProtectedResourceMetadata) UnmarshalJSON(data []byte) error {
	fields, err := rawObject(data)
	if err != nil {
		return err
	}
	*m = ProtectedResourceMetadata{
		Resource:               rawStringOf(fields["resource"]),
		AuthorizationServers:   rawStringsOf(fields["authorization_servers"]),
		ScopesSupported:        scopesOf(rawStringsOf(fields["scopes_supported"])),
		BearerMethodsSupported: rawStringsOf(fields["bearer_methods_supported"]),
	}
	return nil
}

// Discover reads the authorization server's description from the API host (/.well-known/oauth-authorization-server). It fails with an
// OAuthError (OAuthBadResponse) when the description's issuer is not exactly the base URL (as NewOAuth keeps it, without a trailing slash),
// or it names none (RFC 8414).
func (o *OAuth) Discover(ctx context.Context) (*OAuthMetadata, error) {
	var meta OAuthMetadata
	if err := o.getJSON(ctx, o.config.BaseURL+"/.well-known/oauth-authorization-server", &meta); err != nil {
		return nil, err
	}
	if meta.Issuer == "" || meta.Issuer != o.config.BaseURL {
		return nil, &OAuthError{Code: OAuthBadResponse, Description: "the server describes itself as " + strconv.Quote(meta.Issuer) + ", not exactly as " + strconv.Quote(o.config.BaseURL) + " (the base URL without its trailing slash; RFC 8414)", Status: http.StatusOK}
	}
	return &meta, nil
}

// ProtectedResource reads the API's description as a resource (/.well-known/oauth-protected-resource).
func (o *OAuth) ProtectedResource(ctx context.Context) (*ProtectedResourceMetadata, error) {
	return o.ProtectedResourceAt(ctx, o.config.BaseURL+"/.well-known/oauth-protected-resource")
}

// ProtectedResourceAt reads it from the address a 401 named (see ResourceMetadataURL).
func (o *OAuth) ProtectedResourceAt(ctx context.Context, metadataURL string) (*ProtectedResourceMetadata, error) {
	if problem := addressProblem(metadataURL); problem != "" {
		return nil, &Error{kind: ErrInvalidArgument, Message: "the protected resource metadata address " + problem}
	}
	if err := checkSecureAddress(metadataURL); err != nil {
		return nil, &Error{kind: ErrInvalidArgument, Message: "the protected resource metadata address must be an https address (http only for localhost, 127.0.0.1 and [::1])"}
	}
	var meta ProtectedResourceMetadata
	if err := o.getJSON(ctx, metadataURL, &meta); err != nil {
		return nil, err
	}
	return &meta, nil
}

var resourceMetadataParameter = regexp.MustCompile(`(?i)resource_metadata="([^"]+)"`)

// ResourceMetadataURL is the `resource_metadata` of the WWW-Authenticate header of a 401 or 403 (RFC 9728), where a client that knows only
// the API finds its authorization server; the second result is false when the header does not carry one. The error of a call has the header
// in Error.Header when the server sent it.
func ResourceMetadataURL(wwwAuthenticate string) (string, bool) {
	match := resourceMetadataParameter.FindStringSubmatch(wwwAuthenticate)
	if match == nil {
		return "", false
	}
	return match[1], true
}

// ClientRegistration is what an app sends to register (RFC 7591).
type ClientRegistration struct {
	// Name is shown on the approval screen, up to 100 characters.
	Name string
	// RedirectURIs are 1 to 20 addresses: https, http on a loopback host, or a private-use scheme such as `com.example.app:/oauth2redirect`.
	RedirectURIs []string
	// ClientAuth is ClientAuthNone (the default: a public app that uses PKCE) or ClientAuthClientSecretPost (a confidential app that gets a secret).
	ClientAuth ClientAuthMethod
}

// RegisteredClient is the app the server made. ClientSecret is in the answer once.
type RegisteredClient struct {
	ClientID                string   `json:"client_id"`
	ClientSecret            string   `json:"client_secret,omitempty"`
	ClientIDIssuedAt        int64    `json:"client_id_issued_at"`
	ClientSecretExpiresAt   int64    `json:"client_secret_expires_at"`
	ClientName              string   `json:"client_name"`
	RedirectURIs            []string `json:"redirect_uris"`
	GrantTypes              []string `json:"grant_types"`
	ResponseTypes           []string `json:"response_types"`
	TokenEndpointAuthMethod string   `json:"token_endpoint_auth_method"`
}

// UnmarshalJSON reads the registration answer leniently: only the client_id is required, and a secondary field of an unexpected type (a
// float issue time, say) is left empty, so the one-time client_secret is never lost to a strange field.
func (r *RegisteredClient) UnmarshalJSON(data []byte) error {
	fields, err := rawObject(data)
	if err != nil {
		return err
	}
	*r = RegisteredClient{
		ClientID:                rawStringOf(fields["client_id"]),
		ClientSecret:            rawStringOf(fields["client_secret"]),
		ClientIDIssuedAt:        rawInt64Of(fields["client_id_issued_at"]),
		ClientSecretExpiresAt:   rawInt64Of(fields["client_secret_expires_at"]),
		ClientName:              rawStringOf(fields["client_name"]),
		RedirectURIs:            rawStringsOf(fields["redirect_uris"]),
		GrantTypes:              rawStringsOf(fields["grant_types"]),
		ResponseTypes:           rawStringsOf(fields["response_types"]),
		TokenEndpointAuthMethod: rawStringOf(fields["token_endpoint_auth_method"]),
	}
	return nil
}

// MarshalJSON writes the registration without its client secret, so logging or caching the value as JSON never leaks it: store
// ClientSecret yourself, where secrets are kept.
func (r RegisteredClient) MarshalJSON() ([]byte, error) {
	type plain RegisteredClient
	copied := plain(r)
	copied.ClientSecret = ""
	return json.Marshal(copied)
}

// String hides the secret.
func (r RegisteredClient) String() string {
	return fmt.Sprintf("RegisteredClient{ClientID: %s, ClientName: %q}", r.ClientID, r.ClientName)
}

// GoString is String for %#v.
func (r RegisteredClient) GoString() string { return r.String() }

// Register makes an app (POST /oauth/register), with no login and no review.
func (o *OAuth) Register(ctx context.Context, registration ClientRegistration) (*RegisteredClient, error) {
	if len(registration.RedirectURIs) == 0 {
		return nil, &Error{kind: ErrInvalidArgument, Message: "an app needs at least one redirect URI"}
	}
	method := registration.ClientAuth
	if method == "" {
		method = ClientAuthNone
	}
	if method != ClientAuthNone && method != ClientAuthClientSecretPost {
		return nil, &Error{kind: ErrInvalidArgument, Message: "an app registers with the client authentication method none or client_secret_post"}
	}
	payload := map[string]any{"redirect_uris": registration.RedirectURIs, "token_endpoint_auth_method": string(method)}
	if registration.Name != "" {
		payload["client_name"] = registration.Name
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	endpoint := firstNonEmpty(o.config.RegistrationEndpoint, o.config.BaseURL+"/oauth/register")
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	var registered RegisteredClient
	if err := o.send(request, &registered); err != nil {
		return nil, err
	}
	if registered.ClientID == "" {
		return nil, &OAuthError{Code: OAuthBadResponse, Description: "the registration answer has no client_id"}
	}
	return &registered, nil
}

// ClientMetadataDocument is the JSON an app hosts at its own https address to use that address as its client id, with no registration
// (`client_id_metadata_document_supported`). The server fetches it when someone first approves the app. It is always a public app.
type ClientMetadataDocument struct {
	// ClientID is the address the document is served from: https, with a path.
	ClientID string `json:"client_id"`
	// ClientName is shown on the approval screen.
	ClientName   string   `json:"client_name"`
	RedirectURIs []string `json:"redirect_uris"`
	// ClientURI, LogoURI and the other optional fields of RFC 7591 may be added by the app.
	ClientURI string `json:"client_uri,omitempty"`
	LogoURI   string `json:"logo_uri,omitempty"`
}

// The limits of the server (App\OAuth\ClientMetadata, RedirectUriPolicy).
const (
	maxClientIDLength    = 100
	maxClientNameLength  = 100
	maxRedirectURIs      = 20
	maxRedirectURILength = 2048
)

// browserSchemes are the schemes a browser runs or loads itself, so they never reach an app.
var browserSchemes = map[string]bool{"javascript": true, "vbscript": true, "data": true, "blob": true, "file": true, "filesystem": true, "about": true, "ftp": true, "ws": true, "wss": true}

// checkDocumentAddress is the check the server makes of the address of a client metadata document: https, a host and a path, no query,
// user information or fragment, no dot segment, at most 100 bytes.
func checkDocumentAddress(address string) error {
	invalid := func(why string) error {
		return &Error{kind: ErrInvalidArgument, Message: "the client id of a client metadata document is the https address it is served from, with a path: " + why}
	}
	if address == "" || len(address) > maxClientIDLength {
		return invalid("it is empty or longer than 100 characters")
	}
	if problem := addressProblem(address); problem != "" {
		return invalid("it " + problem)
	}
	parsed, _ := url.Parse(address)
	if parsed.Scheme != "https" || parsed.Path == "" && parsed.RawPath == "" {
		return invalid("it is not an https address with a path")
	}
	if parsed.RawQuery != "" || parsed.ForceQuery || strings.Contains(address, "?") || parsed.Fragment != "" || strings.Contains(address, "#") {
		return invalid("it has a query or a fragment")
	}
	for _, segment := range strings.Split(parsed.EscapedPath(), "/") {
		if decoded, err := url.PathUnescape(segment); err == nil && (decoded == "." || decoded == "..") {
			return invalid("it has a dot segment")
		}
	}
	return nil
}

// checkRedirectURI is the redirect policy of the server (RFC 8252 section 7.1): https, http on a loopback host, or a private-use scheme
// (a reverse domain name) with a path; no user information, no fragment, no scheme a browser handles itself.
func checkRedirectURI(redirect string) error {
	invalid := func(why string) error {
		return &Error{kind: ErrInvalidArgument, Message: "a redirect URI " + why}
	}
	if redirect == "" || len(redirect) > maxRedirectURILength {
		return invalid("is empty or longer than 2048 characters")
	}
	for i := 0; i < len(redirect); i++ {
		if c := redirect[i]; c <= 0x20 || c == 0x7f || c == '\\' {
			return invalid("has a space, a control character or a backslash")
		}
	}
	parsed, err := url.Parse(redirect)
	if err != nil || parsed.Scheme == "" {
		return invalid("needs a scheme and a host")
	}
	if parsed.User != nil || strings.Contains(parsed.Host, "@") {
		return invalid("must not contain user information")
	}
	if parsed.Fragment != "" || strings.Contains(redirect, "#") {
		return invalid("must not contain a fragment")
	}
	scheme := strings.ToLower(parsed.Scheme)
	if parsed.Hostname() == "" {
		path := parsed.Path
		if path == "" {
			path = parsed.Opaque
		}
		if scheme == "http" || scheme == "https" || browserSchemes[scheme] || !strings.Contains(scheme, ".") || path == "" {
			return invalid("needs a scheme and a host (or a private-use scheme such as com.example.app:/oauth2redirect)")
		}
		return nil
	}
	if scheme == "http" && !isLoopbackHost(strings.ToLower(parsed.Hostname())) {
		return invalid("may use http only for localhost, 127.0.0.1 and [::1]")
	}
	if browserSchemes[scheme] {
		return invalid("must use https, loopback http or an application scheme")
	}
	return nil
}

// JSON validates the document as the server does and writes it with the fixed fields a public app has. It fails with ErrInvalidArgument
// for a client id that is not an https address with a path, no query, user information, fragment or dot segment, of at most 100
// characters; a name that is empty or over 100 characters; 1 to 20 redirect URIs that are not https (http only for localhost, 127.0.0.1
// and [::1]) or private-use schemes.
func (d ClientMetadataDocument) JSON() ([]byte, error) {
	if err := checkDocumentAddress(d.ClientID); err != nil {
		return nil, err
	}
	if strings.TrimSpace(d.ClientName) == "" || len(d.ClientName) > maxClientNameLength {
		return nil, &Error{kind: ErrInvalidArgument, Message: "a client metadata document needs a client_name of 1 to 100 characters"}
	}
	if len(d.RedirectURIs) < 1 || len(d.RedirectURIs) > maxRedirectURIs {
		return nil, &Error{kind: ErrInvalidArgument, Message: "a client metadata document needs 1 to 20 redirect_uris"}
	}
	for _, redirect := range d.RedirectURIs {
		if err := checkRedirectURI(redirect); err != nil {
			return nil, err
		}
	}
	return json.Marshal(struct {
		ClientMetadataDocument
		GrantTypes    []string `json:"grant_types"`
		ResponseTypes []string `json:"response_types"`
		AuthMethod    string   `json:"token_endpoint_auth_method"`
	}{d, []string{"authorization_code", "refresh_token"}, []string{"code"}, string(ClientAuthNone)})
}

var verifierPattern = regexp.MustCompile(`^[A-Za-z0-9\-._~]{43,128}$`)

// NewCodeVerifier is a random PKCE code verifier (RFC 7636): 43 characters of the unreserved set, from 32 random bytes.
func NewCodeVerifier() (string, error) {
	return randomToken(32)
}

// CodeChallenge is the S256 challenge of a verifier: the Base64 URL encoding, without padding, of its SHA-256.
func CodeChallenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func randomToken(n int) (string, error) {
	raw := make([]byte, n)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("traderspost: no secure random numbers: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

// AuthorizationParams is what an authorization request is built from.
type AuthorizationParams struct {
	// RedirectURI is where the person comes back to: one the app registered, exactly.
	RedirectURI string
	// Scopes are the permissions to ask for. Empty asks for the read scopes only (`read:account`, `read:trading`).
	Scopes []Scope
	// State ties the answer to this request. Empty makes a random one (the better choice).
	State string
	// Resource (RFC 8707) is the API address; the server accepts `https://api.traderspost.io` with or without the trailing slash, so leave it out unless a server asks.
	Resource string
}

// AuthorizationRequest is the sign-in page to send the person to, and what to keep until they come back. Keep CodeVerifier and State
// where the redirect can find them (a session on the server, never the browser's address).
type AuthorizationRequest struct {
	// URL is the page to send the person to.
	URL string
	// State is to be compared with the `state` of the redirect (ParseCallback does).
	State string
	// CodeVerifier is the secret half of the PKCE pair; Exchange sends it.
	CodeVerifier string `json:"-"`
}

// String shows the address and the state, never the code verifier.
func (r AuthorizationRequest) String() string {
	return fmt.Sprintf("AuthorizationRequest{URL: %s, State: %s}", r.URL, r.State)
}

// GoString is String for %#v.
func (r AuthorizationRequest) GoString() string { return r.String() }

// NewAuthorizationRequest builds the authorization request with S256 PKCE and a state. It sends nothing. The authorization endpoint is
// the production page unless the configuration names another (WithMetadata).
func (o *OAuth) NewAuthorizationRequest(params AuthorizationParams) (*AuthorizationRequest, error) {
	if o.config.ClientID == "" {
		return nil, &Error{kind: ErrInvalidArgument, Message: "an authorization request needs the ClientID of the app"}
	}
	if params.RedirectURI == "" {
		return nil, &Error{kind: ErrInvalidArgument, Message: "an authorization request needs a RedirectURI"}
	}
	endpoint := o.config.AuthorizationEndpoint
	if endpoint == "" {
		if o.config.BaseURL != DefaultBaseURL {
			return nil, &Error{kind: ErrInvalidArgument, Message: "another server than " + DefaultBaseURL + " says where its sign-in page is: use Discover and OAuthConfig.WithMetadata"}
		}
		endpoint = DefaultAuthorizationURL
	}
	verifier, err := NewCodeVerifier()
	if err != nil {
		return nil, err
	}
	state := params.State
	if state == "" {
		if state, err = randomToken(24); err != nil {
			return nil, err
		}
	}
	query := url.Values{
		"response_type":         {"code"},
		"client_id":             {o.config.ClientID},
		"redirect_uri":          {params.RedirectURI},
		"state":                 {state},
		"code_challenge":        {CodeChallenge(verifier)},
		"code_challenge_method": {"S256"},
	}
	if len(params.Scopes) > 0 {
		query.Set("scope", joinScopes(params.Scopes))
	}
	if params.Resource != "" {
		query.Set("resource", params.Resource)
	}
	separator := "?"
	if strings.Contains(endpoint, "?") {
		separator = "&"
	}
	return &AuthorizationRequest{URL: endpoint + separator + query.Encode(), State: state, CodeVerifier: verifier}, nil
}

// ParseCallback reads the address the person came back to and returns the authorization code. It refuses, with an OAuthError and before
// anything else, a redirect whose state is not the one of the request (OAuthStateMismatch) or whose `iss` is not the issuer of the
// authorization server (OAuthIssuerMismatch, RFC 9207); a `state`, `iss` or `code` given more than once is such a refusal too (a code
// repeated is OAuthMissingCode). Then it returns the server's own refusal (`access_denied` when the person said no)
// or, when there is none, the code. issuer is the `issuer` of Discover. The code works once.
func ParseCallback(callbackURL, state, issuer string) (string, error) {
	if state == "" || issuer == "" {
		return "", &Error{kind: ErrInvalidArgument, Message: "ParseCallback needs the state of the request and the issuer of the server"}
	}
	parsed, err := url.Parse(callbackURL)
	if err != nil {
		// The error of url.Parse quotes the whole address, which holds the code and the state.
		return "", &Error{kind: ErrInvalidArgument, Message: "the redirect is not an address"}
	}
	if !parsed.IsAbs() {
		return "", &Error{kind: ErrInvalidArgument, Message: "the redirect is not an absolute address"}
	}
	query := parsed.Query()
	if !onceAndEqual(query["state"], state) {
		return "", &OAuthError{Code: OAuthStateMismatch, Description: "the redirect does not belong to the sign-in that was started, so it was ignored"}
	}
	if !onceAndEqual(query["iss"], issuer) {
		return "", &OAuthError{Code: OAuthIssuerMismatch, Description: "the redirect came from another authorization server than " + issuer}
	}
	if code := query.Get("error"); code != "" {
		return "", &OAuthError{Code: code, Description: query.Get("error_description")}
	}
	codes := query["code"]
	if len(codes) != 1 || codes[0] == "" {
		return "", &OAuthError{Code: OAuthMissingCode, Description: "the redirect carries no code, or more than one"}
	}
	return codes[0], nil
}

// onceAndEqual is true when the parameter was given exactly once and is the expected value (compared in constant time).
func onceAndEqual(values []string, want string) bool {
	return len(values) == 1 && subtle.ConstantTimeCompare([]byte(values[0]), []byte(want)) == 1
}

// TokenSet is what the token endpoint gives: store it, and use AccessToken with WithToken. Its fields are public: to keep it between
// runs, store AccessToken, RefreshToken, ExpiresAt and Scopes yourself (where secrets are kept) and rebuild it with a TokenSet literal. It
// has no JSON form of the tokens on purpose: json.Marshal leaves AccessToken and RefreshToken out, so a TokenSet logged as JSON is safe.
type TokenSet struct {
	AccessToken string `json:"-"`
	// TokenType is `Bearer`.
	TokenType string
	// RefreshToken renews the access token; it is replaced at each renewal, so store the new one. Empty when the grant has none.
	RefreshToken string `json:"-"`
	// Scopes are what the token may do, which can be less than was asked.
	Scopes []Scope
	// ExpiresAt is when the access token stops working, from the time of the answer (zero when the server did not say).
	ExpiresAt time.Time
}

// Expired says whether the access token is past ExpiresAt, or will be within margin: renew before a call, not after the 401.
func (t TokenSet) Expired(margin time.Duration) bool {
	// time.Until saturates, so a huge margin cannot overflow the way adding it to the clock could. The instant of expiry counts as
	// expired: a clock as coarse as Windows's can read the same time twice.
	return !t.ExpiresAt.IsZero() && time.Until(t.ExpiresAt) <= margin
}

// String hides the tokens.
func (t TokenSet) String() string {
	return fmt.Sprintf("TokenSet{Scopes: %v, ExpiresAt: %s}", t.Scopes, t.ExpiresAt.Format(time.RFC3339))
}

// GoString is String for %#v.
func (t TokenSet) GoString() string { return t.String() }

// ExchangeParams is the redirect's code and what goes with it.
type ExchangeParams struct {
	// Code is a secret, as CodeVerifier is: printing, logging and JSON of the params leave both out.
	Code string `json:"-"`
	// RedirectURI is the one of the authorization request, exactly.
	RedirectURI string
	// CodeVerifier is the one of the AuthorizationRequest.
	CodeVerifier string `json:"-"`
	// Resource is optional (RFC 8707), as in the request.
	Resource string
}

// String shows where the code goes back to, never the code or the verifier.
func (p ExchangeParams) String() string {
	return fmt.Sprintf("ExchangeParams{RedirectURI: %s, Resource: %s}", p.RedirectURI, p.Resource)
}

// GoString is String for %#v.
func (p ExchangeParams) GoString() string { return p.String() }

// Exchange trades the code for tokens. A code works once: using it again is an `invalid_grant` that also revokes what it issued.
//
// After any error that leaves no answer (ctx, a timeout, a lost connection) or an unusable one, count the code as spent: never send it
// again; sign in again.
func (o *OAuth) Exchange(ctx context.Context, params ExchangeParams) (*TokenSet, error) {
	if params.Code == "" || params.RedirectURI == "" {
		return nil, &Error{kind: ErrInvalidArgument, Message: "an exchange needs the code and the redirect URI"}
	}
	if !verifierPattern.MatchString(params.CodeVerifier) {
		return nil, &Error{kind: ErrInvalidArgument, Message: "the code verifier must be 43 to 128 characters of A-Z a-z 0-9 - . _ ~"}
	}
	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {params.Code},
		"redirect_uri":  {params.RedirectURI},
		"code_verifier": {params.CodeVerifier},
	}
	if params.Resource != "" {
		form.Set("resource", params.Resource)
	}
	return o.token(ctx, form, "")
}

// RefreshParams is what renews an access token.
type RefreshParams struct {
	// RefreshToken is a secret: printing, logging and JSON of the params leave it out.
	RefreshToken string `json:"-"`
	// Scopes asks for fewer scopes than the grant has; the new access token carries only those. A scope the grant never had is an `invalid_scope`.
	Scopes   []Scope
	Resource string
}

// String shows what is asked for, never the refresh token.
func (p RefreshParams) String() string {
	return fmt.Sprintf("RefreshParams{Scopes: %v, Resource: %s}", p.Scopes, p.Resource)
}

// GoString is String for %#v.
func (p RefreshParams) GoString() string { return p.String() }

// Refresh renews the access token. The refresh token rotates: store the one in the result. A server that answers none keeps the old one
// valid, so the result carries it.
//
// After any error that leaves no answer (ctx, a timeout, a lost connection) or an unusable one, count the refresh token as spent: never
// send it again, which revokes the grant; sign in again. So give it a ctx that does not end with one caller's request
// (context.WithoutCancel); the HTTP client's timeout still ends it.
func (o *OAuth) Refresh(ctx context.Context, params RefreshParams) (*TokenSet, error) {
	if params.RefreshToken == "" {
		return nil, &Error{kind: ErrInvalidArgument, Message: "a refresh needs the refresh token"}
	}
	form := url.Values{"grant_type": {"refresh_token"}, "refresh_token": {params.RefreshToken}}
	if len(params.Scopes) > 0 {
		form.Set("scope", joinScopes(params.Scopes))
	}
	if params.Resource != "" {
		form.Set("resource", params.Resource)
	}
	return o.token(ctx, form, params.RefreshToken)
}

func (o *OAuth) token(ctx context.Context, form url.Values, previousRefresh string) (*TokenSet, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, firstNonEmpty(o.config.TokenEndpoint, o.config.BaseURL+"/oauth/token"), nil)
	if err != nil {
		return nil, err
	}
	switch o.config.ClientAuth {
	case ClientAuthClientSecretBasic:
		credentials := formEscape(o.config.ClientID) + ":" + formEscape(o.config.ClientSecret)
		request.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(credentials)))
	case ClientAuthClientSecretPost:
		form.Set("client_id", o.config.ClientID)
		form.Set("client_secret", o.config.ClientSecret)
	default:
		form.Set("client_id", o.config.ClientID)
	}
	if o.config.ClientAuth == ClientAuthClientSecretBasic {
		// The id is in the Basic header, and Basic and a secret in the body are never both.
		form.Del("client_secret")
	}
	encoded := form.Encode()
	request.Body = io.NopCloser(strings.NewReader(encoded))
	request.ContentLength = int64(len(encoded))
	request.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(encoded)), nil }
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	var answer struct {
		AccessToken  json.RawMessage `json:"access_token"`
		TokenType    json.RawMessage `json:"token_type"`
		ExpiresIn    json.RawMessage `json:"expires_in"`
		RefreshToken json.RawMessage `json:"refresh_token"`
		Scope        json.RawMessage `json:"scope"`
	}
	if err := o.send(request, &answer); err != nil {
		return nil, err
	}
	// Only the access token is required: the code is spent when this answer arrives, so a secondary field of an unexpected type is
	// treated as absent rather than losing the tokens.
	accessToken, _ := rawString(answer.AccessToken)
	if accessToken == "" {
		return nil, &OAuthError{Code: OAuthBadResponse, Description: "the token answer has no access_token", Status: http.StatusOK}
	}
	tokenType := "Bearer"
	if given, ok := rawString(answer.TokenType); ok && given != "" {
		if !strings.EqualFold(given, "bearer") {
			return nil, &OAuthError{Code: OAuthBadResponse, Description: "the token answer has the token type " + strconv.Quote(given) + ", and only bearer tokens are supported", Status: http.StatusOK}
		}
		tokenType = given
	}
	refreshToken, _ := rawString(answer.RefreshToken)
	if refreshToken == "" {
		refreshToken = previousRefresh
	}
	scope, _ := rawString(answer.Scope)
	set := &TokenSet{AccessToken: accessToken, TokenType: tokenType, RefreshToken: refreshToken, Scopes: splitScopes(scope)}
	// A number of seconds that is zero or negative means the token is expired now; absent, null, NaN or unreadable means no expiry is known.
	if seconds, ok := rawNumber(answer.ExpiresIn); ok && !math.IsNaN(seconds) {
		if seconds <= 0 {
			set.ExpiresAt = time.Now()
		} else {
			wait, _ := clampSeconds(seconds)
			set.ExpiresAt = time.Now().Add(wait)
		}
	}
	return set, nil
}

// maxWaitSeconds is the longest an expiry or a wait is taken at (ten years): a hostile number must not overflow a Duration.
const maxWaitSeconds = 315360000

// rawString is the value of a JSON string; false for an absent, null or non-string value.
func rawString(raw json.RawMessage) (string, bool) {
	var value *string
	if len(raw) == 0 || json.Unmarshal(raw, &value) != nil || value == nil {
		return "", false
	}
	return *value, true
}

// rawNumber is a number given as a JSON number or a numeric string; false for anything else (absent, null, not a number). An out of range
// number is +Inf or -Inf.
func rawNumber(raw json.RawMessage) (float64, bool) {
	var number json.Number
	if len(raw) == 0 || json.Unmarshal(raw, &number) != nil {
		return 0, false
	}
	seconds, err := strconv.ParseFloat(string(number), 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return 0, false
	}
	return seconds, true
}

// rawObject is the members of a JSON object, an error for anything else.
func rawObject(data []byte) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	return fields, nil
}

func rawStringOf(raw json.RawMessage) string {
	value, _ := rawString(raw)
	return value
}

// rawStringsOf is a JSON array of strings, nil for anything else; an element that is not a string is left out.
func rawStringsOf(raw json.RawMessage) []string {
	var items []json.RawMessage
	if len(raw) == 0 || json.Unmarshal(raw, &items) != nil {
		return nil
	}
	var values []string
	for _, item := range items {
		if value, ok := rawString(item); ok {
			values = append(values, value)
		}
	}
	return values
}

func rawBoolOf(raw json.RawMessage) bool {
	var value bool
	return len(raw) != 0 && json.Unmarshal(raw, &value) == nil && value
}

// rawInt64Of is a JSON number as a whole number (a fraction is cut), 0 for anything else.
func rawInt64Of(raw json.RawMessage) int64 {
	var number json.Number
	if len(raw) == 0 || json.Unmarshal(raw, &number) != nil {
		return 0
	}
	value, err := strconv.ParseFloat(string(number), 64)
	if err != nil || math.IsNaN(value) || math.Abs(value) >= 1<<62 {
		return 0
	}
	return int64(value)
}

func scopesOf(names []string) []Scope {
	if names == nil {
		return nil
	}
	scopes := make([]Scope, len(names))
	for i, name := range names {
		scopes[i] = Scope(name)
	}
	return scopes
}

// clampSeconds turns seconds into a Duration of at most ten years; false for NaN, zero and negative numbers.
func clampSeconds(seconds float64) (time.Duration, bool) {
	if math.IsNaN(seconds) || seconds <= 0 {
		return 0, false
	}
	if seconds > maxWaitSeconds {
		seconds = maxWaitSeconds
	}
	return time.Duration(seconds * float64(time.Second)), true
}

// formEscape is the application/x-www-form-urlencoded encoding RFC 6749 asks for the Basic credentials: a space is "+", only A-Z a-z 0-9
// "-" "." "_" "~" stay, every other byte is %XX in capitals.
func formEscape(value string) string {
	return url.QueryEscape(value)
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func (o *OAuth) getJSON(ctx context.Context, target string, out any) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	return o.send(request, out)
}

// oauthBodyLimit is the most an OAuth endpoint's answer is read to: they are small, and a larger one is not one of theirs.
const oauthBodyLimit = 1 << 20

// kindOfTransportError is ErrTimeout for a deadline that passed (of the context or of the HTTP client), ErrConnection for anything else.
func kindOfTransportError(err error) Kind {
	var network net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &network) && network.Timeout()) {
		return ErrTimeout
	}
	return ErrConnection
}

// send sends the request without a bearer token, follows no redirect, and reads an answer of 2xx as JSON into out and any other as an OAuthError.
func (o *OAuth) send(request *http.Request, out any) error {
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", "traderspost-go/"+Version)

	response, err := o.client.Do(request)
	if err != nil {
		return &Error{kind: kindOfTransportError(err), Message: "the OAuth request to " + request.URL.Host + " failed", cause: err, unprinted: callersCode(o.config.HTTPClient)}
	}
	decodeGzip(response)
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, oauthBodyLimit+1))
	// A whole success answer is kept when the connection breaks after it: it may hold the only copy of the new refresh token.
	if err != nil && (response.StatusCode >= 300 || !json.Valid(body)) {
		return &Error{kind: kindOfTransportError(err), Message: "the OAuth answer of " + request.URL.Host + " could not be read", cause: err, unprinted: callersCode(o.config.HTTPClient)}
	}
	if len(body) > oauthBodyLimit {
		return &OAuthError{Code: OAuthBadResponse, Description: request.URL.Host + " answered with more than 1 MiB, which is not an OAuth answer", Status: response.StatusCode}
	}
	if response.StatusCode >= 300 {
		refusal := &OAuthError{
			Status:     response.StatusCode,
			RetryAfter: parseRetryAfter(response.Header.Get("Retry-After"), time.Now()),
			Challenge:  response.Header.Get("WWW-Authenticate"),
		}
		var parsed struct {
			Error       string `json:"error"`
			Description string `json:"error_description"`
		}
		if json.Unmarshal(body, &parsed) == nil && parsed.Error != "" {
			refusal.Code, refusal.Description = parsed.Error, parsed.Description
		} else {
			refusal.Code = OAuthBadResponse
			refusal.Description = fmt.Sprintf("%s answered %d with no OAuth error", request.URL.Host, response.StatusCode)
		}
		return refusal
	}
	if err := json.Unmarshal(body, out); err != nil {
		return &OAuthError{Code: OAuthBadResponse, Description: "the answer of " + request.URL.Host + " is not JSON: " + err.Error(), Status: response.StatusCode}
	}
	return nil
}
