package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/TradersPost/traderspost-go-sdk"
)

// A stand-in for the token endpoint, so this program sends nothing to a real server. Leave HTTPClient out in your app.
type fakeServer struct{}

func (fakeServer) RoundTrip(*http.Request) (*http.Response, error) {
	body := `{"access_token":"example-access-token","token_type":"Bearer","expires_in":3600,` +
		`"refresh_token":"example-refresh-token","scope":"read:account read:trading"}`

	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}, nil
}

func main() {
	err := signIn(context.Background())
	if err == nil {
		return
	}

	var refusal *traderspost.OAuthError
	switch {
	case errors.As(err, &refusal):
		// The person said no (access_denied), a wrong state, a refused code.
		log.Fatal(refusal.Code, ": ", refusal.Description)
	case traderspost.IsTimeout(err) || errors.Is(err, traderspost.ErrConnection):
		// No answer, or too slow.
		log.Fatal(err)
	default:
		log.Fatal(err)
	}
}

func signIn(ctx context.Context) error {
	const redirectURI = "https://app.example/callback"
	const issuer = "https://api.traderspost.io"

	// 1. Make the helpers with your app. They need no token and no client. A confidential app adds ClientSecret.
	oauth, err := traderspost.NewOAuth(traderspost.OAuthConfig{
		ClientID:   "example-app",
		HTTPClient: &http.Client{Transport: fakeServer{}},
	})
	if err != nil {
		return err
	}

	// 2. Build the authorization request: keep State and CodeVerifier on your server, in the person's session, and send them to URL.
	request, err := oauth.NewAuthorizationRequest(traderspost.AuthorizationParams{
		RedirectURI: redirectURI,
		Scopes:      traderspost.DefaultScopes(),
	})
	if err != nil {
		return err
	}

	fmt.Println("send the person to", request.URL)

	// 3. The person approves, and the server sends them back to your redirect address. Here is that address, made up.
	callback := redirectURI + "?code=example-code&state=" + url.QueryEscape(request.State) + "&iss=" + url.QueryEscape(issuer)

	// 4. Read the redirect: the code comes only when the state is yours and the answer is from the server you asked.
	code, err := traderspost.ParseCallback(callback, request.State, issuer)
	if err != nil {
		return err
	}

	// 5. Trade the code for tokens. A code works once.
	tokens, err := oauth.Exchange(ctx, traderspost.ExchangeParams{Code: code, RedirectURI: redirectURI, CodeVerifier: request.CodeVerifier})
	if err != nil {
		return err
	}

	// 6. Use the access token as the token of the client: it acts for the person who approved.
	client, err := traderspost.NewClient(traderspost.WithToken(tokens.AccessToken))
	if err != nil {
		return err
	}

	fmt.Println("signed in with", strings.Join(scopeNames(tokens.Scopes), " "), "- the client is", fmt.Sprintf("%T", client))

	// 7. Renew when the access token is (nearly) expired, and store the new refresh token: it changes at each renewal. The margin of
	// two hours is more than the made-up token's 3600 seconds, so this example takes the renewal path.
	if tokens.Expired(2 * time.Hour) {
		// Not a context that can end: the server may rotate the token and the answer must still be read.
		tokens, err = oauth.Refresh(context.WithoutCancel(ctx), traderspost.RefreshParams{RefreshToken: tokens.RefreshToken})
		if err != nil {
			return err
		}

		fmt.Println("renewed, with", strings.Join(scopeNames(tokens.Scopes), " "))
	}

	return nil
}

func scopeNames(scopes []traderspost.Scope) []string {
	names := make([]string, len(scopes))
	for i, scope := range scopes {
		names[i] = string(scope)
	}

	return names
}
