package contracttest_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	traderspost "github.com/TradersPost/traderspost-go-sdk"
)

func oauthHelpers(t *testing.T, config traderspost.OAuthConfig) *traderspost.OAuth {
	t.Helper()
	config.BaseURL = baseURL(t)
	o, err := traderspost.NewOAuth(config)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

// bodiesTo returns the bodies the mock recorded for a path, oldest first.
func bodiesTo(t *testing.T, path string) []string {
	t.Helper()
	var all []struct {
		Path string `json:"path"`
		Body string `json:"body"`
	}
	if err := json.Unmarshal(mock(t, "/__requests"), &all); err != nil {
		t.Fatal(err)
	}
	var found []string
	for _, r := range all {
		if r.Path == path {
			found = append(found, r.Body)
		}
	}
	return found
}

func TestSigningInFromTheAuthorizationRequestToARefreshedToken(t *testing.T) {
	mock(t, "/__reset")
	o := oauthHelpers(t, traderspost.OAuthConfig{ClientID: "contract-public"})
	meta, err := o.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !meta.AuthorizationResponseIssParameterSupported || !strings.HasSuffix(meta.TokenEndpoint, "/oauth/token") {
		t.Fatalf("metadata %+v", meta)
	}
	o = oauthHelpers(t, traderspost.OAuthConfig{ClientID: "contract-public"}.WithMetadata(meta))

	request, err := o.NewAuthorizationRequest(traderspost.AuthorizationParams{RedirectURI: "https://app.example/cb", Scopes: traderspost.DefaultScopes()})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(request.URL, meta.AuthorizationEndpoint+"?") {
		t.Fatalf("url %s", request.URL)
	}

	code, err := traderspost.ParseCallback("https://app.example/cb?code=contract-code&state="+url.QueryEscape(request.State)+"&iss="+url.QueryEscape(meta.Issuer), request.State, meta.Issuer)
	if err != nil {
		t.Fatal(err)
	}
	set, err := o.Exchange(context.Background(), traderspost.ExchangeParams{Code: code, RedirectURI: "https://app.example/cb", CodeVerifier: request.CodeVerifier})
	if err != nil {
		t.Fatal(err)
	}
	if set.AccessToken != "contract-access-1" || set.RefreshToken != "contract-refresh" || set.Expired(0) {
		t.Fatalf("set %v", set)
	}
	sent, err := url.ParseQuery(bodiesTo(t, "/oauth/token")[0])
	if err != nil {
		t.Fatal(err)
	}
	// The code_challenge of the authorization URL is S256 of the verifier the SDK later sent.
	parsedRequest, err := url.Parse(request.URL)
	if err != nil || parsedRequest.Query().Get("code_challenge") != traderspost.CodeChallenge(sent.Get("code_verifier")) || sent.Get("code_verifier") != request.CodeVerifier {
		t.Fatalf("the challenge of the request is not S256 of the verifier on the wire: %v %v", sent, err)
	}

	renewed, err := o.Refresh(context.Background(), traderspost.RefreshParams{RefreshToken: set.RefreshToken, Scopes: []traderspost.Scope{traderspost.ScopeReadAccount}})
	if err != nil {
		t.Fatal(err)
	}
	if renewed.AccessToken != "contract-access-2" || renewed.RefreshToken != "contract-refresh-2" || len(renewed.Scopes) != 1 {
		t.Fatalf("renewed %v", renewed)
	}

}

func TestAConfidentialAppProvesItselfAsPostOrBasicAndAWrongSecretIsRefused(t *testing.T) {
	for _, method := range []traderspost.ClientAuthMethod{traderspost.ClientAuthClientSecretPost, traderspost.ClientAuthClientSecretBasic} {
		o := oauthHelpers(t, traderspost.OAuthConfig{ClientID: "contract-confidential", ClientSecret: "contract-secret", ClientAuth: method})
		if _, err := o.Refresh(context.Background(), traderspost.RefreshParams{RefreshToken: "contract-refresh"}); err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		wrong := oauthHelpers(t, traderspost.OAuthConfig{ClientID: "contract-confidential", ClientSecret: "wrong", ClientAuth: method})
		_, err := wrong.Refresh(context.Background(), traderspost.RefreshParams{RefreshToken: "contract-refresh"})
		var refusal *traderspost.OAuthError
		if !errors.As(err, &refusal) || refusal.Code != "invalid_client" || refusal.Status != 401 {
			t.Fatalf("%s: %v", method, err)
		}
		if (method == traderspost.ClientAuthClientSecretBasic) != strings.HasPrefix(refusal.Challenge, "Basic") {
			t.Errorf("%s: challenge %q", method, refusal.Challenge)
		}
	}
}

func TestTheErrorsOfTheTokenEndpointAreOAuthErrors(t *testing.T) {
	o := oauthHelpers(t, traderspost.OAuthConfig{ClientID: "contract-public"})
	verifier, _ := traderspost.NewCodeVerifier()
	cases := map[string]struct {
		call func() error
		code string
	}{
		"a used code": {func() error {
			_, err := o.Exchange(context.Background(), traderspost.ExchangeParams{Code: "contract-used-code", RedirectURI: "https://a/cb", CodeVerifier: verifier})
			return err
		}, "invalid_grant"},
		"a revoked refresh token": {func() error {
			_, err := o.Refresh(context.Background(), traderspost.RefreshParams{RefreshToken: "contract-revoked"})
			return err
		}, "invalid_grant"},
		"a scope the grant never had": {func() error {
			_, err := o.Refresh(context.Background(), traderspost.RefreshParams{RefreshToken: "contract-refresh", Scopes: []traderspost.Scope{"read:everything"}})
			return err
		}, "invalid_scope"},
		"another resource": {func() error {
			_, err := o.Refresh(context.Background(), traderspost.RefreshParams{RefreshToken: "contract-refresh", Resource: "https://other.example/"})
			return err
		}, "invalid_target"},
	}
	for name, c := range cases {
		var refusal *traderspost.OAuthError
		if err := c.call(); !errors.As(err, &refusal) || refusal.Code != c.code || refusal.Status != 400 {
			t.Errorf("%s: %v", name, err)
		}
	}

	limited := oauthHelpers(t, traderspost.OAuthConfig{ClientID: "contract-limited"})
	_, err := limited.Refresh(context.Background(), traderspost.RefreshParams{RefreshToken: "contract-refresh"})
	var refusal *traderspost.OAuthError
	if !errors.As(err, &refusal) || refusal.Code != "temporarily_unavailable" || refusal.Status != 429 || refusal.RetryAfter != time.Second {
		t.Fatalf("err %v", err)
	}
}

func TestTheRefreshTokenRotatesAndAnOldOneRevokesTheChain(t *testing.T) {
	o := oauthHelpers(t, traderspost.OAuthConfig{ClientID: "contract-public"})
	refresh := func(token string) (*traderspost.TokenSet, error) {
		return o.Refresh(context.Background(), traderspost.RefreshParams{RefreshToken: token})
	}

	first, err := refresh("contract-rot-go.0")
	if err != nil || first.RefreshToken != "contract-rot-go.1" {
		t.Fatalf("first %+v %v", first, err)
	}
	second, err := refresh(first.RefreshToken)
	if err != nil || second.RefreshToken != "contract-rot-go.2" {
		t.Fatalf("second %+v %v", second, err)
	}
	// In this order: it is using the old token that revokes the chain.
	for _, used := range []struct{ name, token string }{
		{"an old token", "contract-rot-go.0"},
		{"the newest token of a revoked chain", "contract-rot-go.2"},
	} {
		var refusal *traderspost.OAuthError
		if _, err := refresh(used.token); !errors.As(err, &refusal) || refusal.Code != "invalid_grant" || refusal.Status != 400 {
			t.Errorf("%s: %v", used.name, err)
		}
	}
}

func TestRegisteringAnAppAndReadingTheProtectedResource(t *testing.T) {
	o := oauthHelpers(t, traderspost.OAuthConfig{})
	public, err := o.Register(context.Background(), traderspost.ClientRegistration{Name: "My app", RedirectURIs: []string{"https://app.example/cb"}})
	if err != nil || public.ClientID != "contract-public" || public.ClientSecret != "" {
		t.Fatalf("%v %v", public, err)
	}
	confidential, err := o.Register(context.Background(), traderspost.ClientRegistration{RedirectURIs: []string{"https://app.example/cb"}, ClientAuth: traderspost.ClientAuthClientSecretPost})
	if err != nil || confidential.ClientSecret != "contract-secret" {
		t.Fatalf("%v %v", confidential, err)
	}
	_, err = o.Register(context.Background(), traderspost.ClientRegistration{RedirectURIs: make([]string, 21)})
	var refusal *traderspost.OAuthError
	if !errors.As(err, &refusal) || refusal.Code != "invalid_redirect_uri" {
		t.Fatalf("err %v", err)
	}

	resource, err := o.ProtectedResource(context.Background())
	if err != nil || len(resource.AuthorizationServers) != 1 {
		t.Fatalf("%v %v", resource, err)
	}
}
