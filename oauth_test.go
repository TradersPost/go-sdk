package traderspost

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

type oauthVectors struct {
	PKCE struct {
		Verifier  string `json:"verifier"`
		Challenge string `json:"challenge"`
	} `json:"pkce"`
	Scopes        []Scope `json:"scopes"`
	DefaultScopes []Scope `json:"defaultScopes"`
	Callbacks     struct {
		State  string `json:"state"`
		Issuer string `json:"issuer"`
		Cases  []struct {
			Name        string `json:"name"`
			URL         string `json:"url"`
			Code        string `json:"code"`
			Error       string `json:"error"`
			Description string `json:"description"`
			Failure     string `json:"failure"`
		} `json:"cases"`
	} `json:"callbacks"`
	Basic struct {
		ClientID      string `json:"clientId"`
		ClientSecret  string `json:"clientSecret"`
		Encoded       string `json:"encoded"`
		Authorization string `json:"authorization"`
	} `json:"basic"`
}

func loadVectors(t *testing.T) oauthVectors {
	t.Helper()
	raw, err := os.ReadFile("testdata/oauth_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors oauthVectors
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	return vectors
}

// oauthServer answers the token endpoint with `reply` and keeps what it was sent.
type oauthServer struct {
	*httptest.Server
	last   *http.Request
	body   string
	form   url.Values
	status int
	reply  string
	header http.Header
}

func newOAuthServer(t *testing.T, status int, reply string) *oauthServer {
	t.Helper()
	s := &oauthServer{status: status, reply: reply, header: http.Header{}}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.last = r
		body, _ := io.ReadAll(r.Body)
		s.body = string(body)
		s.form, _ = url.ParseQuery(s.body)
		for name, values := range s.header {
			w.Header()[name] = values
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(s.status)
		_, _ = io.WriteString(w, s.reply)
	}))
	t.Cleanup(s.Close)
	return s
}

func newOAuth(t *testing.T, server *oauthServer, config OAuthConfig) *OAuth {
	t.Helper()
	config.BaseURL = server.URL
	o, err := NewOAuth(config)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func TestTheCodeChallengeIsTheOneOfTheRFC7636Example(t *testing.T) {
	vectors := loadVectors(t)
	if got := CodeChallenge(vectors.PKCE.Verifier); got != vectors.PKCE.Challenge {
		t.Fatalf("challenge %s, want %s", got, vectors.PKCE.Challenge)
	}
}

func TestACodeVerifierIsRandomAndAllowedByTheStandard(t *testing.T) {
	first, err := NewCodeVerifier()
	if err != nil {
		t.Fatal(err)
	}
	second, _ := NewCodeVerifier()
	if !verifierPattern.MatchString(first) || first == second {
		t.Fatalf("verifiers %q and %q", first, second)
	}
}

func TestTheScopesAndTheDefaultsAreTheOnesOfTheAPI(t *testing.T) {
	vectors := loadVectors(t)
	all := []Scope{ScopeReadAccount, ScopeReadTrading, ScopeWriteConfig, ScopeWriteTradingPaper, ScopeWriteTradingLive, ScopeStreamMarket, ScopeStreamTrading}
	if joinScopes(all) != joinScopes(vectors.Scopes) || joinScopes(DefaultScopes()) != joinScopes(vectors.DefaultScopes) {
		t.Fatalf("scopes %v defaults %v, want %v and %v", all, DefaultScopes(), vectors.Scopes, vectors.DefaultScopes)
	}
}

func TestAnAuthorizationRequestCarriesPKCEAndAState(t *testing.T) {
	o, err := NewOAuth(OAuthConfig{ClientID: "app-1"})
	if err != nil {
		t.Fatal(err)
	}
	request, err := o.NewAuthorizationRequest(AuthorizationParams{RedirectURI: "https://app.example/cb", Scopes: []Scope{ScopeReadAccount, ScopeWriteTradingLive}, Resource: "https://api.traderspost.io/"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(request.URL, DefaultAuthorizationURL+"?") {
		t.Fatalf("url %s", request.URL)
	}
	parsed, _ := url.Parse(request.URL)
	query := parsed.Query()
	want := map[string]string{
		"response_type": "code", "client_id": "app-1", "redirect_uri": "https://app.example/cb", "scope": "read:account write:trading:live",
		"state": request.State, "code_challenge": CodeChallenge(request.CodeVerifier), "code_challenge_method": "S256", "resource": "https://api.traderspost.io/",
	}
	for name, value := range want {
		if query.Get(name) != value {
			t.Errorf("%s = %q, want %q", name, query.Get(name), value)
		}
	}
	if len(request.State) < 16 || !verifierPattern.MatchString(request.CodeVerifier) {
		t.Errorf("state %q verifier %q", request.State, request.CodeVerifier)
	}
}

func TestAnAuthorizationRequestWithoutScopesLeavesThemOutSoTheServerAsksForTheReadOnes(t *testing.T) {
	o, _ := NewOAuth(OAuthConfig{ClientID: "app-1"})
	request, err := o.NewAuthorizationRequest(AuthorizationParams{RedirectURI: "https://app.example/cb", State: "mine"})
	if err != nil {
		t.Fatal(err)
	}
	parsed, _ := url.Parse(request.URL)
	if parsed.Query().Has("scope") || parsed.Query().Get("state") != "mine" {
		t.Fatalf("url %s", request.URL)
	}
}

func TestAnAuthorizationRequestForAnotherServerNeedsItsSignInPage(t *testing.T) {
	o, _ := NewOAuth(OAuthConfig{ClientID: "app-1", BaseURL: "http://127.0.0.1:9"})
	if _, err := o.NewAuthorizationRequest(AuthorizationParams{RedirectURI: "https://app.example/cb"}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("err %v", err)
	}
	o, _ = NewOAuth(OAuthConfig{ClientID: "app-1", BaseURL: "http://127.0.0.1:9"}.WithMetadata(&OAuthMetadata{AuthorizationEndpoint: "http://127.0.0.1:9/oauth/authorize"}))
	request, err := o.NewAuthorizationRequest(AuthorizationParams{RedirectURI: "https://app.example/cb"})
	if err != nil || !strings.HasPrefix(request.URL, "http://127.0.0.1:9/oauth/authorize?") {
		t.Fatalf("%v %v", request, err)
	}
}

func TestTheRedirectIsReadAsTheVectorsSay(t *testing.T) {
	vectors := loadVectors(t)
	for _, c := range vectors.Callbacks.Cases {
		t.Run(c.Name, func(t *testing.T) {
			code, err := ParseCallback(c.URL, vectors.Callbacks.State, vectors.Callbacks.Issuer)
			var refusal *OAuthError
			switch {
			case c.Code != "":
				if err != nil || code != c.Code {
					t.Fatalf("code %q err %v", code, err)
				}
			case c.Error != "":
				if !errors.As(err, &refusal) || refusal.Code != c.Error || refusal.Description != c.Description || refusal.Status != 0 {
					t.Fatalf("err %v", err)
				}
			default:
				want := map[string]string{"state": OAuthStateMismatch, "issuer": OAuthIssuerMismatch, "code": OAuthMissingCode}[c.Failure]
				if !errors.As(err, &refusal) || refusal.Code != want || code != "" || refusal.Status != 0 {
					t.Fatalf("code %q err %v, want %s", code, err, want)
				}
			}
		})
	}
}

func TestACallbackNeedsTheStateAndTheIssuerToCompareWith(t *testing.T) {
	if _, err := ParseCallback("https://a.example/cb?code=x", "", "https://api.example"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("err %v", err)
	}
	if _, err := ParseCallback("https://a.example/cb?code=x&state=s", "s", ""); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("err %v", err)
	}
}

const goodToken = `{"access_token":"a1","token_type":"Bearer","expires_in":3600,"refresh_token":"r2","scope":"read:account read:trading"}`

func TestAPublicAppExchangesTheCodeWithItsClientIdAndTheVerifierAndNoSecret(t *testing.T) {
	server := newOAuthServer(t, 200, goodToken)
	o := newOAuth(t, server, OAuthConfig{ClientID: "app-1"})
	verifier := loadVectors(t).PKCE.Verifier
	before := time.Now()
	set, err := o.Exchange(context.Background(), ExchangeParams{Code: "c1", RedirectURI: "https://app.example/cb", CodeVerifier: verifier, Resource: "https://api.traderspost.io/"})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"grant_type": "authorization_code", "code": "c1", "redirect_uri": "https://app.example/cb", "code_verifier": verifier, "client_id": "app-1", "resource": "https://api.traderspost.io/"} {
		if server.form.Get(name) != want {
			t.Errorf("%s = %q, want %q", name, server.form.Get(name), want)
		}
	}
	if server.form.Has("client_secret") || server.last.Header.Get("Authorization") != "" {
		t.Errorf("a public app sent a secret: %v %q", server.form, server.last.Header.Get("Authorization"))
	}
	if server.last.URL.Path != "/oauth/token" || server.last.Header.Get("Content-Type") != "application/x-www-form-urlencoded" || !strings.HasPrefix(server.last.Header.Get("User-Agent"), "traderspost-go/") {
		t.Errorf("request %s %v", server.last.URL.Path, server.last.Header)
	}
	if set.AccessToken != "a1" || set.RefreshToken != "r2" || joinScopes(set.Scopes) != "read:account read:trading" || set.ExpiresAt.Before(before.Add(59*time.Minute)) {
		t.Errorf("set %+v", set)
	}
	if set.Expired(0) || !set.Expired(2*time.Hour) {
		t.Errorf("expiry %v", set.ExpiresAt)
	}
}

func TestAConfidentialAppSendsItsSecretInTheBodyOrAsBasicNeverBoth(t *testing.T) {
	server := newOAuthServer(t, 200, goodToken)
	verifier := loadVectors(t).PKCE.Verifier
	post := newOAuth(t, server, OAuthConfig{ClientID: "app 1", ClientSecret: "s:3cret"})
	if _, err := post.Exchange(context.Background(), ExchangeParams{Code: "c", RedirectURI: "https://a/cb", CodeVerifier: verifier}); err != nil {
		t.Fatal(err)
	}
	if server.form.Get("client_secret") != "s:3cret" || server.form.Get("client_id") != "app 1" || server.last.Header.Get("Authorization") != "" {
		t.Errorf("post: %v %q", server.form, server.last.Header.Get("Authorization"))
	}
	basic := newOAuth(t, server, OAuthConfig{ClientID: "app 1", ClientSecret: "s:3cret", ClientAuth: ClientAuthClientSecretBasic})
	if _, err := basic.Exchange(context.Background(), ExchangeParams{Code: "c", RedirectURI: "https://a/cb", CodeVerifier: verifier}); err != nil {
		t.Fatal(err)
	}
	raw, _ := base64.StdEncoding.DecodeString(strings.TrimPrefix(server.last.Header.Get("Authorization"), "Basic "))
	if string(raw) != "app+1:s%3A3cret" || server.form.Has("client_secret") || server.form.Has("client_id") {
		t.Errorf("basic: %q %v", raw, server.form)
	}
}

func TestTheBasicCredentialsAreEncodedAsTheSharedVectorSays(t *testing.T) {
	vector := loadVectors(t).Basic
	server := newOAuthServer(t, 200, goodToken)
	o := newOAuth(t, server, OAuthConfig{ClientID: vector.ClientID, ClientSecret: vector.ClientSecret, ClientAuth: ClientAuthClientSecretBasic})
	if _, err := o.Refresh(context.Background(), RefreshParams{RefreshToken: "r1"}); err != nil {
		t.Fatal(err)
	}
	if got := server.last.Header.Get("Authorization"); got != vector.Authorization {
		t.Errorf("Authorization %q, want %q", got, vector.Authorization)
	}
	if got := formEscape(vector.ClientID) + ":" + formEscape(vector.ClientSecret); got != vector.Encoded {
		t.Errorf("encoded %q, want %q", got, vector.Encoded)
	}
}

func TestASecretWithoutAMethodIsSentInTheBodyAsClientSecretPost(t *testing.T) {
	server := newOAuthServer(t, 200, goodToken)
	o := newOAuth(t, server, OAuthConfig{ClientID: "app-1", ClientSecret: "s3"})
	if _, err := o.Refresh(context.Background(), RefreshParams{RefreshToken: "r1"}); err != nil {
		t.Fatal(err)
	}
	if server.form.Get("client_secret") != "s3" || server.form.Get("client_id") != "app-1" || server.last.Header.Get("Authorization") != "" {
		t.Errorf("form %v header %q", server.form, server.last.Header.Get("Authorization"))
	}
}

func TestARefreshKeepsTheOldRefreshTokenWhenTheAnswerHasNoNewOneAndCanAskForFewerScopes(t *testing.T) {
	server := newOAuthServer(t, 200, `{"access_token":"a9","token_type":"Bearer","expires_in":60,"scope":"read:account"}`)
	o := newOAuth(t, server, OAuthConfig{ClientID: "app-1"})
	set, err := o.Refresh(context.Background(), RefreshParams{RefreshToken: "r1", Scopes: []Scope{ScopeReadAccount}})
	if err != nil {
		t.Fatal(err)
	}
	if server.form.Get("grant_type") != "refresh_token" || server.form.Get("refresh_token") != "r1" || server.form.Get("scope") != "read:account" || server.form.Get("client_id") != "app-1" {
		t.Errorf("form %v", server.form)
	}
	if set.AccessToken != "a9" || set.RefreshToken != "r1" {
		t.Errorf("set %+v", set)
	}
}

func TestAnErrorOfTheTokenEndpointIsAnOAuthErrorWithTheStatusTheChallengeAndTheWait(t *testing.T) {
	server := newOAuthServer(t, 429, `{"error":"temporarily_unavailable","error_description":"Too many requests."}`)
	server.header.Set("Retry-After", "7")
	server.header.Set("WWW-Authenticate", `Basic realm="oauth"`)
	o := newOAuth(t, server, OAuthConfig{ClientID: "app-1"})
	_, err := o.Refresh(context.Background(), RefreshParams{RefreshToken: "r1"})
	var refusal *OAuthError
	if !errors.As(err, &refusal) {
		t.Fatalf("err %v", err)
	}
	if refusal.Code != "temporarily_unavailable" || refusal.Status != 429 || refusal.RetryAfter != 7*time.Second || refusal.Challenge != `Basic realm="oauth"` || refusal.Description != "Too many requests." {
		t.Errorf("refusal %+v", refusal)
	}
	if !strings.Contains(refusal.Error(), "temporarily_unavailable") || strings.Contains(refusal.Error(), "r1") {
		t.Errorf("message %q", refusal.Error())
	}
}

func TestAnAnswerThatIsNotOAuthIsABadResponseAndNoRedirectIsFollowed(t *testing.T) {
	target := newOAuthServer(t, 200, goodToken)
	redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/oauth/token", http.StatusTemporaryRedirect)
	}))
	defer redirecting.Close()
	o, _ := NewOAuth(OAuthConfig{ClientID: "app-1", BaseURL: redirecting.URL})
	_, err := o.Refresh(context.Background(), RefreshParams{RefreshToken: "r1"})
	var refusal *OAuthError
	if !errors.As(err, &refusal) || refusal.Code != OAuthBadResponse || refusal.Status != http.StatusTemporaryRedirect {
		t.Fatalf("err %v", err)
	}
	if target.last != nil {
		t.Fatal("the redirect was followed, with the secret")
	}
}

func TestAConnectionFailureIsTheClientsErrorNotAnOAuthError(t *testing.T) {
	o, _ := NewOAuth(OAuthConfig{ClientID: "app-1", BaseURL: "http://127.0.0.1:1"})
	_, err := o.Discover(context.Background())
	var oauthErr *OAuthError
	if errors.As(err, &oauthErr) || !errors.Is(err, ErrConnection) {
		t.Fatalf("err %v", err)
	}
}

func TestTheArgumentsOfAnExchangeAndARefreshAreCheckedBeforeAnythingIsSent(t *testing.T) {
	o, _ := NewOAuth(OAuthConfig{ClientID: "app-1", BaseURL: "http://127.0.0.1:1"})
	for name, call := range map[string]func() error{
		"no code": func() error {
			_, err := o.Exchange(context.Background(), ExchangeParams{RedirectURI: "https://a/cb", CodeVerifier: loadVectors(t).PKCE.Verifier})
			return err
		},
		"short verifier": func() error {
			_, err := o.Exchange(context.Background(), ExchangeParams{Code: "c", RedirectURI: "https://a/cb", CodeVerifier: "short"})
			return err
		},
		"no refresh": func() error { _, err := o.Refresh(context.Background(), RefreshParams{}); return err },
	} {
		if err := call(); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestTheConfigurationIsCheckedWhenTheHelpersAreMade(t *testing.T) {
	for name, config := range map[string]OAuthConfig{
		"a base that is no address": {BaseURL: "api.example"},
		"basic without a secret":    {ClientID: "a", ClientAuth: ClientAuthClientSecretBasic},
		"a method nobody knows":     {ClientID: "a", ClientAuth: "private_key_jwt"},
	} {
		if _, err := NewOAuth(config); !errors.Is(err, ErrConfiguration) {
			t.Errorf("%s: %v", name, err)
		}
	}
	o, err := NewOAuth(OAuthConfig{ClientID: "a", ClientSecret: "s"})
	if err != nil || o.config.ClientAuth != ClientAuthClientSecretPost {
		t.Errorf("a secret means client_secret_post: %v %v", o, err)
	}
}

func TestDiscoveryAndRegistrationReadAndSendWhatTheStandardsSay(t *testing.T) {
	server := newOAuthServer(t, 200, "")
	server.reply = `{"issuer":"` + server.URL + `","authorization_endpoint":"https://app.example/oauth/authorize","token_endpoint":"https://api.example/oauth/token","registration_endpoint":"https://api.example/oauth/register","scopes_supported":["read:account"],"authorization_response_iss_parameter_supported":true,"client_id_metadata_document_supported":true}`
	o := newOAuth(t, server, OAuthConfig{})
	meta, err := o.Discover(context.Background())
	if err != nil || server.last.URL.Path != "/.well-known/oauth-authorization-server" || meta.Issuer != server.URL || !meta.AuthorizationResponseIssParameterSupported || !meta.ClientIDMetadataDocumentSupported || len(meta.ScopesSupported) != 1 {
		t.Fatalf("%+v %v", meta, err)
	}
	if server.last.Header.Get("Authorization") != "" {
		t.Error("discovery sent a bearer token")
	}

	server.status, server.reply = 201, `{"client_id":"new-1","client_secret":"s3","client_secret_expires_at":0,"redirect_uris":["https://app.example/cb"],"token_endpoint_auth_method":"client_secret_post"}`
	registered, err := o.Register(context.Background(), ClientRegistration{Name: "My app", RedirectURIs: []string{"https://app.example/cb"}, ClientAuth: ClientAuthClientSecretPost})
	if err != nil || registered.ClientID != "new-1" || registered.ClientSecret != "s3" {
		t.Fatalf("%+v %v", registered, err)
	}
	var sent map[string]any
	if err := json.Unmarshal([]byte(server.body), &sent); err != nil || sent["token_endpoint_auth_method"] != "client_secret_post" || sent["client_name"] != "My app" || fmt.Sprint(sent["redirect_uris"]) != "[https://app.example/cb]" {
		t.Errorf("registration body %s (%v)", server.body, err)
	}
	if server.last.Method != http.MethodPost || server.last.URL.Path != "/oauth/register" || server.last.Header.Get("Content-Type") != "application/json" {
		t.Errorf("request %s %s %v", server.last.Method, server.last.URL.Path, server.last.Header)
	}
	if _, err := o.Register(context.Background(), ClientRegistration{}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("err %v", err)
	}
	if _, err := o.Register(context.Background(), ClientRegistration{RedirectURIs: []string{"https://app.example/cb"}, ClientAuth: ClientAuthClientSecretBasic}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("client_secret_basic is refused client-side: %v", err)
	}
}

func TestTheProtectedResourceIsReadFromTheDefaultAddressOrTheOneAChallengeNames(t *testing.T) {
	server := newOAuthServer(t, 200, `{"resource":"https://api.example/","authorization_servers":["https://api.example"],"bearer_methods_supported":["header"]}`)
	o := newOAuth(t, server, OAuthConfig{})
	if meta, err := o.ProtectedResource(context.Background()); err != nil || meta.AuthorizationServers[0] != "https://api.example" || server.last.URL.Path != "/.well-known/oauth-protected-resource" {
		t.Fatalf("%+v %v", meta, err)
	}
	named, ok := ResourceMetadataURL(`Bearer realm="api", error="invalid_token", resource_metadata="` + server.URL + `/custom"`)
	if !ok || named != server.URL+"/custom" {
		t.Fatalf("%q %v", named, ok)
	}
	if _, err := o.ProtectedResourceAt(context.Background(), named); err != nil || server.last.URL.Path != "/custom" {
		t.Fatalf("%v %s", err, server.last.URL.Path)
	}
	if _, ok := ResourceMetadataURL(`Bearer realm="api"`); ok {
		t.Error("found a resource_metadata that is not there")
	}
}

func TestAClientMetadataDocumentIsValidatedAndWrittenAsAPublicApp(t *testing.T) {
	document := ClientMetadataDocument{ClientID: "https://app.example/oauth/client.json", ClientName: "My app", RedirectURIs: []string{"https://app.example/cb"}}
	raw, err := document.JSON()
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["client_id"] != document.ClientID || decoded["token_endpoint_auth_method"] != "none" || decoded["client_name"] != "My app" {
		t.Errorf("document %s", raw)
	}
	for name, bad := range map[string]ClientMetadataDocument{
		"http":         {ClientID: "http://app.example/c.json", ClientName: "x", RedirectURIs: []string{"https://a/cb"}},
		"no path":      {ClientID: "https://app.example", ClientName: "x", RedirectURIs: []string{"https://a/cb"}},
		"no name":      {ClientID: "https://app.example/c.json", RedirectURIs: []string{"https://a/cb"}},
		"no redirects": {ClientID: "https://app.example/c.json", ClientName: "x"},
	} {
		if _, err := bad.JSON(); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestNoSecretIsInTheTextOfAnyTypeOfTheHelpers(t *testing.T) {
	config := OAuthConfig{ClientID: "app-1", ClientSecret: "hunter2"}
	helpers, err := NewOAuth(config)
	if err != nil {
		t.Fatal(err)
	}
	request := AuthorizationRequest{URL: "https://x.example/authorize?state=st", State: "st", CodeVerifier: "verifier-hunter2"}
	tokens := TokenSet{AccessToken: "hunter2-access", RefreshToken: "hunter2-refresh", Scopes: []Scope{ScopeReadAccount}}
	registered := RegisteredClient{ClientID: "app-1", ClientSecret: "hunter2", ClientName: "My app"}
	failure := &OAuthError{Code: "invalid_grant", Description: "the code is used", Status: 400}

	for name, value := range map[string]any{
		"config": config, "config pointer": &config, "helpers": helpers,
		"request": request, "request pointer": &request,
		"tokens": tokens, "tokens pointer": &tokens,
		"registered": registered, "registered pointer": &registered,
		"error": failure,
	} {
		for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
			if text := fmt.Sprintf(format, value); strings.Contains(text, "hunter2") {
				t.Errorf("%s with %s shows a secret: %s", name, format, text)
			}
		}
	}
}

func TestTheHelpersOnlyTalkHTTPSExceptToTheMachineYouAreOn(t *testing.T) {
	for name, config := range map[string]OAuthConfig{
		"an http base":                {BaseURL: "http://api.example"},
		"an http sign-in page":        {AuthorizationEndpoint: "http://app.example/oauth/authorize"},
		"an http token endpoint":      {TokenEndpoint: "http://api.example/oauth/token"},
		"an http registration":        {RegistrationEndpoint: "http://api.example/oauth/register"},
		"a lookalike of localhost":    {BaseURL: "http://localhost.example"},
		"a subdomain of localhost":    {BaseURL: "http://app.localhost:8089"},
		"a sign-in page with no host": {AuthorizationEndpoint: "https:///authorize"},
	} {
		config.ClientID = "a"
		if _, err := NewOAuth(config); !errors.Is(err, ErrConfiguration) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// WithMetadata passes what a server announced through the same check.
	if _, err := NewOAuth(OAuthConfig{ClientID: "a"}.WithMetadata(&OAuthMetadata{TokenEndpoint: "http://evil.example/token"})); !errors.Is(err, ErrConfiguration) {
		t.Errorf("metadata: %v", err)
	}
	o, _ := NewOAuth(OAuthConfig{ClientID: "a"})
	if _, err := o.ProtectedResourceAt(context.Background(), "http://evil.example/meta"); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("protected resource: %v", err)
	}
	for _, base := range []string{"http://localhost:8089", "http://127.0.0.1:8089", "http://[::1]:8089", "https://api.example"} {
		if _, err := NewOAuth(OAuthConfig{ClientID: "a", BaseURL: base}); err != nil {
			t.Errorf("%s: %v", base, err)
		}
	}
}

func TestDiscoveryRefusesAServerThatDoesNotNameItselfTheAddressItWasReadFrom(t *testing.T) {
	for name, reply := range map[string]string{
		"another issuer": `{"issuer":"https://evil.example"}`,
		"no issuer":      `{"token_endpoint":"https://api.example/oauth/token"}`,
	} {
		server := newOAuthServer(t, 200, reply)
		o := newOAuth(t, server, OAuthConfig{})
		_, err := o.Discover(context.Background())
		var refusal *OAuthError
		if !errors.As(err, &refusal) || refusal.Code != OAuthBadResponse {
			t.Errorf("%s: %v", name, err)
		}
	}
	// The issuer is the base URL exactly: a slash more is another address.
	server := newOAuthServer(t, 200, "")
	server.reply = `{"issuer":"` + server.URL + `/"}`
	var refusal *OAuthError
	if _, err := newOAuth(t, server, OAuthConfig{}).Discover(context.Background()); !errors.As(err, &refusal) || refusal.Code != OAuthBadResponse {
		t.Errorf("a trailing slash on the issuer: %v", err)
	}
	// A base URL given with a trailing slash is used without it, so the issuer without the slash is the one expected.
	server.reply = `{"issuer":"` + server.URL + `"}`
	o, err := NewOAuth(OAuthConfig{BaseURL: server.URL + "/"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.Discover(context.Background()); err != nil {
		t.Errorf("a base URL with a trailing slash: %v", err)
	}
}

func TestATokenAnswerWithAnOddSecondaryFieldStillGivesTheTokens(t *testing.T) {
	for name, reply := range map[string]string{
		"a string expiry and null fields": `{"access_token":"a1","expires_in":"3600","scope":null,"token_type":null,"refresh_token":null}`,
		"a float expiry":                  `{"access_token":"a1","expires_in":3600.5,"scope":7,"token_type":5,"refresh_token":[]}`,
		"an unreadable expiry":            `{"access_token":"a1","expires_in":"soon","token_type":"bearer"}`,
	} {
		server := newOAuthServer(t, 200, reply)
		set, err := newOAuth(t, server, OAuthConfig{ClientID: "a"}).Refresh(context.Background(), RefreshParams{RefreshToken: "r1"})
		if err != nil || set.AccessToken != "a1" || set.RefreshToken != "r1" || len(set.Scopes) != 0 {
			t.Errorf("%s: %+v %v", name, set, err)
			continue
		}
		if (name != "an unreadable expiry") != (!set.ExpiresAt.IsZero()) {
			t.Errorf("%s: expires at %v", name, set.ExpiresAt)
		}
	}
}

func TestOnlyABearerTokenIsAccepted(t *testing.T) {
	server := newOAuthServer(t, 200, `{"access_token":"a1","token_type":"DPoP"}`)
	_, err := newOAuth(t, server, OAuthConfig{ClientID: "a"}).Refresh(context.Background(), RefreshParams{RefreshToken: "r1"})
	var refusal *OAuthError
	if !errors.As(err, &refusal) || refusal.Code != OAuthBadResponse {
		t.Fatalf("err %v", err)
	}
	server = newOAuthServer(t, 200, `{"access_token":"a1","token_type":"BEARER"}`)
	if set, err := newOAuth(t, server, OAuthConfig{ClientID: "a"}).Refresh(context.Background(), RefreshParams{RefreshToken: "r1"}); err != nil || set.AccessToken != "a1" {
		t.Fatalf("%+v %v", set, err)
	}
}

func TestAHostileExpiryOrWaitIsClampedAndNeverOverflows(t *testing.T) {
	limit := 315360000 * time.Second
	for _, expiresIn := range []string{"1e30", "9223372036854775807", `"1e999"`, "1e999"} {
		server := newOAuthServer(t, 200, `{"access_token":"a1","expires_in":`+expiresIn+`}`)
		set, err := newOAuth(t, server, OAuthConfig{ClientID: "a"}).Refresh(context.Background(), RefreshParams{RefreshToken: "r1"})
		if err != nil {
			t.Fatalf("%s: %v", expiresIn, err)
		}
		if remaining := time.Until(set.ExpiresAt); remaining <= 0 || remaining > limit {
			t.Errorf("%s: expires in %v", expiresIn, remaining)
		}
	}
	for _, expiresIn := range []string{"-5", "0", `"0"`, `"-1"`} {
		server := newOAuthServer(t, 200, `{"access_token":"a1","expires_in":`+expiresIn+`}`)
		set, err := newOAuth(t, server, OAuthConfig{ClientID: "a"}).Refresh(context.Background(), RefreshParams{RefreshToken: "r1"})
		if err != nil || set.ExpiresAt.IsZero() || !set.Expired(0) {
			t.Errorf("%s is expired now, not unlimited: %+v %v", expiresIn, set, err)
		}
	}
	for _, expiresIn := range []string{`"NaN"`, "null", `"soon"`} {
		server := newOAuthServer(t, 200, `{"access_token":"a1","expires_in":`+expiresIn+`}`)
		set, err := newOAuth(t, server, OAuthConfig{ClientID: "a"}).Refresh(context.Background(), RefreshParams{RefreshToken: "r1"})
		if err != nil || !set.ExpiresAt.IsZero() || set.Expired(time.Hour) {
			t.Errorf("%s has no expiry: %+v %v", expiresIn, set, err)
		}
	}

	now := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	for value, want := range map[string]time.Duration{
		"1e30": limit, "9223372036854775807": limit, "Infinity": limit, "NaN": 0, "-3": 0, "7": 7 * time.Second, "1.5": 1500 * time.Millisecond, "": 0, "soon": 0,
		now.Add(90 * time.Second).Format(http.TimeFormat): 90 * time.Second,
		now.Add(-time.Hour).Format(http.TimeFormat):       0,
		"Fri, 31 Dec 9999 23:59:59 GMT":                   limit,
	} {
		if got := parseRetryAfter(value, now); got != want {
			t.Errorf("Retry-After %q = %v, want %v", value, got, want)
		}
	}
}

func TestARateLimitedAnswerCarriesTheWaitFromSecondsOrAnHTTPDate(t *testing.T) {
	for name, c := range map[string]struct {
		header string
		want   func(time.Duration) bool
	}{
		"delta seconds": {"7", func(d time.Duration) bool { return d == 7*time.Second }},
		"an HTTP date":  {time.Now().Add(time.Minute).UTC().Format(http.TimeFormat), func(d time.Duration) bool { return d > 50*time.Second && d <= time.Minute }},
		"a huge number": {"1e30", func(d time.Duration) bool { return d == 315360000*time.Second }},
		"a negative":    {"-4", func(d time.Duration) bool { return d == 0 }},
	} {
		server := newOAuthServer(t, 429, `{"error":"temporarily_unavailable"}`)
		server.header.Set("Retry-After", c.header)
		_, err := newOAuth(t, server, OAuthConfig{ClientID: "a"}).Refresh(context.Background(), RefreshParams{RefreshToken: "r1"})
		var refusal *OAuthError
		if !errors.As(err, &refusal) || !c.want(refusal.RetryAfter) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestAnAnswerThatIsNotAnOAuthAnswerIsABadResponse(t *testing.T) {
	for name, c := range map[string]struct {
		status int
		reply  string
	}{
		"an HTML error":                {500, "<html>Bad gateway</html>"},
		"not JSON":                     {200, "ok"},
		"JSON that is not an object":   {200, "[]"},
		"no access token":              {200, `{"token_type":"Bearer"}`},
		"an empty access token":        {200, `{"access_token":""}`},
		"an access token of a number":  {200, `{"access_token":5}`},
		"an answer over 1 MiB":         {200, `{"access_token":"a1","pad":"` + strings.Repeat("x", 1<<20) + `"}`},
		"an error over 1 MiB":          {400, `{"error":"invalid_grant","error_description":"` + strings.Repeat("x", 1<<20) + `"}`},
		"a JSON error of a wrong kind": {400, `{"error":5}`},
	} {
		server := newOAuthServer(t, c.status, c.reply)
		_, err := newOAuth(t, server, OAuthConfig{ClientID: "a"}).Refresh(context.Background(), RefreshParams{RefreshToken: "r1"})
		var refusal *OAuthError
		if !errors.As(err, &refusal) || refusal.Code != OAuthBadResponse || refusal.Status != c.status {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestAServerThatStallsIsATimeoutOfTheClientNotAnOAuthError(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })

	o, err := NewOAuth(OAuthConfig{ClientID: "a", BaseURL: server.URL, HTTPClient: &http.Client{Timeout: 100 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = o.Refresh(context.Background(), RefreshParams{RefreshToken: "r1"})
	var refusal *OAuthError
	if errors.As(err, &refusal) || !errors.Is(err, ErrTimeout) {
		t.Fatalf("err %v", err)
	}

	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1000")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(slow.Close)
	o, _ = NewOAuth(OAuthConfig{ClientID: "a", BaseURL: slow.URL, HTTPClient: &http.Client{Timeout: 100 * time.Millisecond}})
	if _, err = o.Refresh(context.Background(), RefreshParams{RefreshToken: "r1"}); errors.As(err, &refusal) || !errors.Is(err, ErrTimeout) {
		t.Fatalf("a body that never ends: %v", err)
	}
}

func TestACallbackThatIsNotAnAbsoluteAddressIsAnInvalidArgument(t *testing.T) {
	for _, callback := range []string{"", "/cb?code=x&state=s&iss=i", "cb?code=x&state=s&iss=i", "https://a.example/%zz?code=x"} {
		if _, err := ParseCallback(callback, "s", "i"); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%q: %v", callback, err)
		}
	}
}

func TestAnAuthorizationRequestNeedsAClientIDAndARedirectURI(t *testing.T) {
	o, _ := NewOAuth(OAuthConfig{})
	if _, err := o.NewAuthorizationRequest(AuthorizationParams{RedirectURI: "https://app.example/cb"}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("no client id: %v", err)
	}
	o, _ = NewOAuth(OAuthConfig{ClientID: "a"})
	if _, err := o.NewAuthorizationRequest(AuthorizationParams{}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("no redirect URI: %v", err)
	}
}

func TestAClientIDOfAMetadataDocumentHasNoFragmentAndEmptyOptionalFieldsAreLeftOut(t *testing.T) {
	for _, id := range []string{"https://app.example/c.json#", "https://app.example/c.json#x", "https://app.example/c#.json"} {
		document := ClientMetadataDocument{ClientID: id, ClientName: "x", RedirectURIs: []string{"https://a/cb"}}
		if _, err := document.JSON(); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v", id, err)
		}
	}
	raw, err := ClientMetadataDocument{ClientID: "https://app.example/c.json", ClientName: "x", RedirectURIs: []string{"https://a/cb"}}.JSON()
	if err != nil || strings.Contains(string(raw), "client_uri") || strings.Contains(string(raw), "logo_uri") {
		t.Errorf("%s %v", raw, err)
	}
}

func TestAHugeMarginNeverOverflowsExpired(t *testing.T) {
	soon := TokenSet{ExpiresAt: time.Now().Add(time.Hour)}
	if !soon.Expired(time.Duration(math.MaxInt64)) || soon.Expired(time.Duration(math.MinInt64)) {
		t.Error("a huge margin gave the wrong answer")
	}
	if (TokenSet{}).Expired(time.Duration(math.MaxInt64)) {
		t.Error("a token with no expiry is never expired")
	}
}

func TestARepeatedStateIssuerOrCodeIsRefusedWhateverTheOrder(t *testing.T) {
	const base = "https://app.example/cb?"
	for name, c := range map[string]struct{ query, want string }{
		"state twice, different": {"code=c&state=s&state=other&iss=i", OAuthStateMismatch},
		"state twice, same":      {"code=c&state=s&state=s&iss=i", OAuthStateMismatch},
		"iss twice":              {"code=c&state=s&iss=i&iss=i", OAuthIssuerMismatch},
		"code twice":             {"code=c&code=d&state=s&iss=i", OAuthMissingCode},
	} {
		_, err := ParseCallback(base+c.query, "s", "i")
		var refusal *OAuthError
		if !errors.As(err, &refusal) || refusal.Code != c.want {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestARefusalWithAnUnreadableDescriptionIsStillTheRefusal(t *testing.T) {
	_, err := ParseCallback("https://app.example/cb?state=s&iss=i&error=access_denied&error_description=%zz", "s", "i")
	var refusal *OAuthError
	if !errors.As(err, &refusal) || refusal.Code != "access_denied" {
		t.Fatalf("err %v", err)
	}
	_, err = ParseCallback("https://app.example/cb?state=s&iss=i&error=access_denied&error_description=caf%C3%A9+n%C3%A9", "s", "i")
	if !errors.As(err, &refusal) || refusal.Code != "access_denied" {
		t.Fatalf("err %v", err)
	}
}

func TestAnAddressWithUserInfoOrControlCharactersIsAConfigurationErrorThatNeverShowsThePassword(t *testing.T) {
	for name, address := range map[string]string{
		"user info":      "https://user:hunter2@api.example",
		"a user only":    "https://user@api.example",
		"a backslash":    `https://evil.example\@api.example`,
		"a space":        "https://api.example/a b",
		"a newline":      "https://api.example/a\nb",
		"a NUL":          "https://api.example/a\x00b",
		"a DEL":          "https://api.example/a\x7fb",
		"a loopback one": `http://evil.example\@localhost/oauth/token`,
	} {
		for field, config := range map[string]OAuthConfig{
			"base":         {BaseURL: address},
			"token":        {TokenEndpoint: address},
			"sign-in page": {AuthorizationEndpoint: address},
			"registration": {RegistrationEndpoint: address},
		} {
			_, err := NewOAuth(config)
			if !errors.Is(err, ErrConfiguration) {
				t.Errorf("%s as %s: %v", name, field, err)
			} else if strings.Contains(err.Error(), "hunter2") {
				t.Errorf("%s as %s shows the password: %v", name, field, err)
			}
		}
	}
	o, _ := NewOAuth(OAuthConfig{ClientID: "a"})
	_, err := o.ProtectedResourceAt(context.Background(), "https://user:hunter2@api.example/meta")
	if !errors.Is(err, ErrInvalidArgument) || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("protected resource: %v", err)
	}
}

func TestATimeoutOfTheHTTPClientIsCheckedAndCapped(t *testing.T) {
	if _, err := NewOAuth(OAuthConfig{ClientID: "a", HTTPClient: &http.Client{Timeout: -time.Second}}); !errors.Is(err, ErrConfiguration) {
		t.Errorf("a negative timeout: %v", err)
	}
	for timeout, want := range map[time.Duration]time.Duration{0: DefaultTimeout, time.Second: time.Second, 24 * time.Hour: time.Hour, time.Duration(math.MaxInt64): time.Hour} {
		o, err := NewOAuth(OAuthConfig{ClientID: "a", HTTPClient: &http.Client{Timeout: timeout}})
		if err != nil || o.client.Timeout != want {
			t.Errorf("timeout %v: %v %v", timeout, o.client.Timeout, err)
		}
	}
}

func TestTheDefaultHTTPClientIsMadeOnceAndReusedByEveryCall(t *testing.T) {
	server := newOAuthServer(t, 200, goodToken)
	o := newOAuth(t, server, OAuthConfig{ClientID: "a"})
	before := o.client
	transport := o.client.Transport
	for i := 0; i < 3; i++ {
		if _, err := o.Refresh(context.Background(), RefreshParams{RefreshToken: "r1"}); err != nil {
			t.Fatal(err)
		}
	}
	if o.client != before || o.client.Transport != transport {
		t.Error("a call built another HTTP client")
	}
	if o.client.Timeout != DefaultTimeout {
		t.Errorf("timeout %v", o.client.Timeout)
	}
}

func TestNoSecretIsInTheJSONOrTheValueFormOfTheTypesThatHoldOne(t *testing.T) {
	config := OAuthConfig{ClientID: "app-1", ClientSecret: "hunter2"}
	helpers, _ := NewOAuth(config)
	request := AuthorizationRequest{URL: "https://x.example/authorize?state=st", State: "st", CodeVerifier: "hunter2-verifier"}
	tokens := TokenSet{AccessToken: "hunter2-access", RefreshToken: "hunter2-refresh", Scopes: []Scope{ScopeReadAccount}}
	registered := RegisteredClient{ClientID: "app-1", ClientSecret: "hunter2", ClientName: "My app"}
	for name, value := range map[string]any{"config": config, "config pointer": &config, "request": request, "tokens": tokens, "registered": registered, "registered pointer": &registered} {
		raw, err := json.Marshal(value)
		if err != nil || strings.Contains(string(raw), "hunter2") {
			t.Errorf("%s as JSON: %s %v", name, raw, err)
		}
	}
	// The value form of the helpers (fmt cannot call the String of an unexported field, so the type itself has it).
	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		if text := fmt.Sprintf(format, *helpers); strings.Contains(text, "hunter2") {
			t.Errorf("*helpers with %s shows the secret: %s", format, text)
		}
	}
	// What is not secret is still written.
	raw, _ := json.Marshal(tokens)
	if !strings.Contains(string(raw), "read:account") {
		t.Errorf("the scopes of a token set are written: %s", raw)
	}
}

func TestATokenSetIsRebuiltFromTheFourFieldsStoredAndRefreshes(t *testing.T) {
	server := newOAuthServer(t, 200, goodToken)
	o := newOAuth(t, server, OAuthConfig{ClientID: "a"})
	first, err := o.Refresh(context.Background(), RefreshParams{RefreshToken: "r1"})
	if err != nil {
		t.Fatal(err)
	}
	stored, err := json.Marshal(map[string]any{"access": first.AccessToken, "refresh": first.RefreshToken, "expires": first.ExpiresAt, "scopes": first.Scopes})
	if err != nil {
		t.Fatal(err)
	}
	var fields struct {
		Access, Refresh string
		Expires         time.Time
		Scopes          []Scope
	}
	if err := json.Unmarshal(stored, &struct {
		Access  *string    `json:"access"`
		Refresh *string    `json:"refresh"`
		Expires *time.Time `json:"expires"`
		Scopes  *[]Scope   `json:"scopes"`
	}{&fields.Access, &fields.Refresh, &fields.Expires, &fields.Scopes}); err != nil {
		t.Fatal(err)
	}
	rebuilt := TokenSet{AccessToken: fields.Access, TokenType: "Bearer", RefreshToken: fields.Refresh, ExpiresAt: fields.Expires, Scopes: fields.Scopes}
	if rebuilt.AccessToken != first.AccessToken || !rebuilt.ExpiresAt.Equal(first.ExpiresAt) || rebuilt.Expired(0) || !rebuilt.Expired(2*time.Hour) {
		t.Fatalf("rebuilt %v from %v", rebuilt, first)
	}
	if _, err := o.Refresh(context.Background(), RefreshParams{RefreshToken: rebuilt.RefreshToken}); err != nil || server.form.Get("refresh_token") != "r2" {
		t.Fatalf("refresh from the rebuilt set: %v %v", err, server.form)
	}
}

func TestARegistrationWithOddSecondaryFieldsStillKeepsTheSecret(t *testing.T) {
	server := newOAuthServer(t, 201, `{"client_id":"new-1","client_secret":"s3","client_id_issued_at":1700000000.5,"client_secret_expires_at":"never","client_name":5,"redirect_uris":"https://a/cb","grant_types":[1,"authorization_code"],"token_endpoint_auth_method":null}`)
	registered, err := newOAuth(t, server, OAuthConfig{}).Register(context.Background(), ClientRegistration{RedirectURIs: []string{"https://app.example/cb"}})
	if err != nil || registered.ClientID != "new-1" || registered.ClientSecret != "s3" || registered.ClientIDIssuedAt != 1700000000 || registered.ClientSecretExpiresAt != 0 || registered.ClientName != "" || len(registered.GrantTypes) != 1 {
		t.Fatalf("%+v %v", registered, err)
	}
}

func TestADescriptionWithOddSecondaryFieldsIsStillRead(t *testing.T) {
	server := newOAuthServer(t, 200, "")
	server.reply = `{"issuer":"` + server.URL + `","token_endpoint":"https://api.example/oauth/token","scopes_supported":"read:account","authorization_response_iss_parameter_supported":"yes","registration_endpoint":7}`
	meta, err := newOAuth(t, server, OAuthConfig{}).Discover(context.Background())
	if err != nil || meta.TokenEndpoint != "https://api.example/oauth/token" || meta.ScopesSupported != nil || meta.AuthorizationResponseIssParameterSupported || meta.RegistrationEndpoint != "" {
		t.Fatalf("%+v %v", meta, err)
	}
}

func TestAMetadataThatLeavesAnEndpointOutKeepsTheOneNamedExplicitly(t *testing.T) {
	config := OAuthConfig{ClientID: "a", TokenEndpoint: "https://api.example/mine/token", RegistrationEndpoint: "https://api.example/mine/register"}.
		WithMetadata(&OAuthMetadata{AuthorizationEndpoint: "https://app.example/authorize", TokenEndpoint: ""})
	if config.TokenEndpoint != "https://api.example/mine/token" || config.RegistrationEndpoint != "https://api.example/mine/register" || config.AuthorizationEndpoint != "https://app.example/authorize" {
		t.Errorf("config %+v", config)
	}
	if kept := (OAuthConfig{TokenEndpoint: "https://api.example/t"}).WithMetadata(nil); kept.TokenEndpoint != "https://api.example/t" {
		t.Errorf("a nil description changed the configuration: %+v", kept)
	}
}

func TestAClientMetadataDocumentIsHeldToTheRulesOfTheServer(t *testing.T) {
	good := func() ClientMetadataDocument {
		return ClientMetadataDocument{ClientID: "https://app.example/c.json", ClientName: "x", RedirectURIs: []string{"https://a.example/cb"}}
	}
	badID := map[string]string{
		"a query":             "https://app.example/c.json?x=1",
		"an empty query":      "https://app.example/c.json?",
		"user info":           "https://user:pw@app.example/c.json",
		"a dot segment":       "https://app.example/a/./c.json",
		"a dotdot segment":    "https://app.example/a/../c.json",
		"an encoded dotdot":   "https://app.example/a/%2e%2e/c.json",
		"over 100 characters": "https://app.example/" + strings.Repeat("a", 90) + ".json",
		"a backslash":         `https://app.example\c.json`,
		"a space":             "https://app.example/c .json",
	}
	for name, id := range badID {
		document := good()
		document.ClientID = id
		if _, err := document.JSON(); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, mutate := range map[string]func(*ClientMetadataDocument){
		"a name over 100 characters": func(d *ClientMetadataDocument) { d.ClientName = strings.Repeat("n", 101) },
		"21 redirect URIs":           func(d *ClientMetadataDocument) { d.RedirectURIs = make([]string, 21) },
		"an http redirect":           func(d *ClientMetadataDocument) { d.RedirectURIs = []string{"http://a.example/cb"} },
		"a javascript redirect":      func(d *ClientMetadataDocument) { d.RedirectURIs = []string{"javascript:alert(1)"} },
		"a redirect with a fragment": func(d *ClientMetadataDocument) { d.RedirectURIs = []string{"https://a.example/cb#x"} },
		"a redirect with user info":  func(d *ClientMetadataDocument) { d.RedirectURIs = []string{"https://u:p@a.example/cb"} },
		"a scheme with no dot":       func(d *ClientMetadataDocument) { d.RedirectURIs = []string{"myapp:/cb"} },
		"a private scheme no path":   func(d *ClientMetadataDocument) { d.RedirectURIs = []string{"com.example.app:"} },
		"an empty redirect":          func(d *ClientMetadataDocument) { d.RedirectURIs = []string{""} },
		"a ws redirect":              func(d *ClientMetadataDocument) { d.RedirectURIs = []string{"ws://localhost/cb"} },
		"a lookalike of localhost":   func(d *ClientMetadataDocument) { d.RedirectURIs = []string{"http://localhost.example/cb"} },
	} {
		document := good()
		mutate(&document)
		if _, err := document.JSON(); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, redirect := range map[string]string{
		"loopback http":   "http://127.0.0.1:8080/cb",
		"localhost":       "http://localhost/cb",
		"ipv6 loopback":   "http://[::1]:9/cb",
		"a custom scheme": "com.example.app:/oauth2redirect",
		"an opaque one":   "com.example.app:oauth2redirect",
	} {
		document := good()
		document.RedirectURIs = []string{redirect}
		if _, err := document.JSON(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestTheParamsOfATokenRequestShowNoSecretAndTheRequestSendsIt(t *testing.T) {
	verifier := "hunter2-" + loadVectors(t).PKCE.Verifier
	exchange := ExchangeParams{Code: "hunter2-code", RedirectURI: "https://app.example/cb", CodeVerifier: verifier}
	refresh := RefreshParams{RefreshToken: "hunter2-refresh", Scopes: []Scope{ScopeReadAccount}}
	var logged strings.Builder
	for _, logger := range []*slog.Logger{slog.New(slog.NewTextHandler(&logged, nil)), slog.New(slog.NewJSONHandler(&logged, nil))} {
		logger.Info("params", "exchange", exchange, "exchange pointer", &exchange, "refresh", refresh, "refresh pointer", &refresh)
	}
	log.New(&logged, "", 0).Println(exchange, &exchange, refresh, &refresh)
	for _, value := range []any{exchange, &exchange, refresh, &refresh, []any{exchange, refresh}, map[string]any{"e": exchange, "r": refresh}} {
		for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
			fmt.Fprintf(&logged, format, value)
		}
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		logged.Write(raw)
	}
	if strings.Contains(logged.String(), "hunter2") {
		t.Errorf("a secret is shown: %s", logged.String())
	}

	server := newOAuthServer(t, 200, goodToken)
	o := newOAuth(t, server, OAuthConfig{ClientID: "a"})
	if _, err := o.Exchange(context.Background(), exchange); err != nil {
		t.Fatal(err)
	}
	if server.form.Get("code") != exchange.Code || server.form.Get("code_verifier") != verifier {
		t.Errorf("the exchange sends the values: %v", server.form)
	}
	if _, err := o.Refresh(context.Background(), refresh); err != nil {
		t.Fatal(err)
	}
	if server.form.Get("refresh_token") != refresh.RefreshToken {
		t.Errorf("the refresh sends the value: %v", server.form)
	}
}

// The answer of a refresh may hold the only copy of the new refresh token: a whole one is kept when the connection breaks after it.
func TestAWholeTokenAnswerSurvivesAConnectionThatBreaksAfterIt(t *testing.T) {
	const token = `{"access_token":"at-1","token_type":"bearer","expires_in":3600,"refresh_token":"rt-2"}`
	compressed := &bytes.Buffer{}
	writer := gzip.NewWriter(compressed)
	_, _ = writer.Write([]byte(token))
	_ = writer.Close()
	chunked := func(status, headers, body string) string {
		return "HTTP/1.1 " + status + "\r\nContent-Type: application/json\r\n" + headers + "Transfer-Encoding: chunked\r\n\r\n" + fmt.Sprintf("%x\r\n%s\r\n", len(body), body)
	}
	cases := map[string]struct {
		wire string
		kept bool
	}{
		"no last chunk":             {chunked("200 OK", "", token), true},
		"gzip, no last chunk":       {chunked("200 OK", "Content-Encoding: gzip\r\n", compressed.String()), true},
		"a length that is too long": {fmt.Sprintf("HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(token)+1, token), true},
		"cut inside the JSON":       {chunked("200 OK", "", token[:len(token)-1]), false},
		"a refusal that is cut":     {chunked("400 Bad Request", "", `{"error":"invalid_grant"}`), false},
	}
	for name, test := range cases {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close() })
		go func() {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			defer connection.Close()
			request, err := http.ReadRequest(bufio.NewReader(connection))
			if err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, request.Body)
			_, _ = io.WriteString(connection, test.wire)
		}()
		oauth, err := NewOAuth(OAuthConfig{ClientID: "c", BaseURL: "http://" + listener.Addr().String()})
		if err != nil {
			t.Fatal(err)
		}
		set, err := oauth.Refresh(context.Background(), RefreshParams{RefreshToken: "rt-1"})
		if kept := err == nil && set.RefreshToken == "rt-2"; kept != test.kept {
			t.Errorf("%s: kept %v, want %v: %v", name, kept, test.kept, err)
		}
	}
}
