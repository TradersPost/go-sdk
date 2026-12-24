# TradersPost Go SDK

The Go client for the [TradersPost API](https://docs.traderspost.io), generated from the API's OpenAPI description. Use it to
read and change your account, strategies, subscriptions, orders and positions from Go code.

| Property | Value |
|---|---|
| Package | module `github.com/TradersPost/traderspost-go-sdk` (import it as `traderspost`) |
| Requires | Go 1.26 or newer |
| API | `https://api.traderspost.io`, version 1 (`/v1`) |
| Status | **Preview.** Version 0.5.0 is published to the Go module proxy. |

## Install

```bash
go get github.com/TradersPost/traderspost-go-sdk
```

## Authentication

Every call sends `Authorization: Bearer <token>`. A token is one of:

- a **personal API token**, made in your account settings, for your own account;
- an **OAuth access token**, which a trader's approval gives your app, for the accounts that approved it.

A token acts for one account and carries the scopes it was given. Live trading needs `write:trading:live`; the default scopes
cover reading, configuration and paper trading. Keep tokens out of source control: read them from the environment. When you
pass no token, `NewClient` reads `TRADERSPOST_TOKEN`; with neither, building the client returns an error (`ErrMissingToken`),
and no call ever sends an empty bearer.

**The default API is production.** Unless you point it elsewhere with `WithBaseURL`, the client talks to `https://api.traderspost.io`, and a token for a live account trades with real money: set it before you run an example against a
development or staging host, or the token goes to production. The only environment variable the client reads for its
settings is `TRADERSPOST_TOKEN`: no variable changes the address, so a stray one cannot send your token to another server.
A token without `write:trading:live` cannot place a live order whatever the address.

## Sign in with OAuth

An app that acts for other people asks each person to approve it instead of asking for their tokens: the OAuth 2.1 authorization code
flow with PKCE (`S256`), which the API supports with refresh tokens and apps that register themselves. The result is an OAuth access
token for [Authentication](#authentication): the account of the person who approved, and the scopes they approved.
`traderspost.OAuth` has one call for each step and needs neither a token nor a client. It sends nothing for the steps that need no server.

1. **Make the helpers** with your app: `traderspost.NewOAuth(traderspost.OAuthConfig{ClientID: id})`. An app is a client id you registered (`oauth.Register(ctx, traderspost.ClientRegistration{...})`), or the
   `https` address of a file it hosts (`ClientMetadataDocument` writes it). A server other than production says where its sign-in
   page is: read it with `oauth.Discover(ctx)` and give it to the helpers with `traderspost.NewOAuth(config.WithMetadata(meta))`. Reading it checks that
   the server's `issuer` is exactly the address you asked, character for character. The helpers use `https` for every address; plain
   `http` is accepted only for `localhost`, `127.0.0.1` and `[::1]`.
2. **Build the authorization request** with `oauth.NewAuthorizationRequest(traderspost.AuthorizationParams{RedirectURI: uri, Scopes: scopes})`: the address to send the person to, the redirect address you
   registered, and the scopes you ask for (`Scope` and `DefaultScopes()`; leave them out and the request names none, which the API reads as the
   two read scopes only; the helpers' default set, which you pass yourself, is read, configuration, paper trading and the two streams,
   never live trading). It returns `URL`, `State` and `CodeVerifier`. Keep the state and the
   code verifier on your server, in the person's session, **never in the address or the browser**.
3. **Send the person to the address.** They sign in to TradersPost and approve or refuse.
4. **Read the redirect** with `traderspost.ParseCallback(callbackURL, state, issuer)`: it gives the code only when the state is the one you kept and the answer
   comes from the authorization server you asked (the `iss` of RFC 9207). A redirect that repeats `state`, `iss` or `code` is refused.
   When the person said no, or anything is wrong, it raises `*OAuthError` (find it with `errors.As`), and the code is not used.
5. **Trade the code for tokens** with `oauth.Exchange(ctx, traderspost.ExchangeParams{...})` and the code verifier. A code works once: using it twice is an
   `invalid_grant` that also revokes the tokens it gave. If the call ends without an answer (a connection or timeout error, or a call
   you cancelled or aborted), or with an answer that cannot be used (a proxy's 5xx, not JSON, too large), the server may already have
   spent the code: start the sign-in again rather than send it twice.
6. **Use the access token** as the token of the client, where you would pass a personal API token ([Authentication](#authentication)).
7. **Renew it** with `oauth.Refresh(ctx, traderspost.RefreshParams{RefreshToken: token})` before it ends (`tokens.Expired(margin)` (margin is a `time.Duration`) says when). The refresh token changes at each renewal:
   **store the new one**, and keep the tokens like passwords. A renewal may ask for fewer scopes than the approval gave, never more.
   A renewal that ends without an answer (a connection or timeout error, or a call you cancelled or aborted), or with an answer that
   cannot be used (a proxy's 5xx, not JSON, too large), may already have spent the old refresh token, and sending a spent one again
   revokes the whole grant: sign the person in again instead of retrying with it.
   A program that renews by itself (a token provider) therefore forgets the refresh token before it sends it, and keeps the new tokens in
   memory before it stores them, so a failure of either step never sends a spent token. It lets a renewal that has started finish and
   keeps its tokens, also when the caller that needed them gives up or the program is about to end.
   Programs that share one stored token need a lock that all of them take. Under it, each reads the stored tokens again and renews only
   if those have expired. It stores them **without** the refresh token before it sends it, so none is there to be sent twice, and stores
   the new tokens before it lets the lock go. If the renewal fails, it puts the old token back and never sends it again itself: another
   program, or a restart, may try it once. A program that finds no refresh token signs the person in again.

The tokens come back as `TokenSet`. The SDK does not store them, does not renew them by itself and does not listen for the
redirect: your app does, in the way its kind of app does it (a web page, a command line tool on a loopback address, a private-use
address scheme on a phone). Printing a `TokenSet` or turning it into JSON leaves the
tokens out on purpose, so store the access token, the refresh token, the expiry and the scopes yourself
(in an encrypted store, like a password) and rebuild the `TokenSet` from them with `traderspost.TokenSet{AccessToken: accessToken, RefreshToken: refreshToken, Scopes: scopes, ExpiresAt: expiresAt}`.

**A server-side app with a secret** (a confidential app) passes it to the helpers (`ClientSecret` of `OAuthConfig`; add `ClientAuth: traderspost.ClientAuthClientSecretBasic` for HTTP Basic), which send it in the body of the
token request, or as HTTP Basic when you choose that: never both. Keep the secret out of source control, as for a token. A public app (a program people
install, a single-page app) has no secret and relies on PKCE.

**Errors.** Every refusal of an OAuth endpoint is `*OAuthError` (find it with `errors.As`), and it is not an error of a call of the API. It carries
`Code`, `Description`, `Status`, `RetryAfter` and `Challenge`: `invalid_grant` (a code or refresh token that is used, expired or revoked: sign the person in again),
`invalid_client` (a wrong secret), `invalid_scope`, `invalid_target`, and `temporarily_unavailable` with the wait it asks for when the
token endpoint's limit of 30 requests a minute for each app and address is passed. A server that cannot be reached is the connection or
timeout error of the SDK, as for any call. The helpers never follow a redirect, because a token request carries a secret: an answer that is
a redirect is a `bad_response`. If you give the helpers your own HTTP client, it must not follow redirects either.

```go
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
```

[`examples/oauth/main.go`](examples/oauth/main.go) is compiled by CI.

**A token that changes while the program runs.** `WithTokenProvider` takes the place of `WithToken`: the client asks your function before
every request and before every streaming session, keeps no value and refreshes nothing. Keep the `TokenSet`, refresh it when it has
`Expired` and return `AccessToken`. A refresh token works once, and sending a spent one revokes the grant, so:

- Calls share one renewal, and it does not end with the call that started it: a timeout or cancellation after the server rotated the
  token would lose the new one. A call may stop waiting; nothing is sent for it, and the renewal goes on.
- Under a lock that holds across processes, the tokens are read again and renewed only if those have expired: another process may have
  done it.
- The refresh token is taken out of the store while it is sent, and put back if the renewal fails. This process then asks for a new
  sign-in; another one, or a restart, tries it once more. A crash in the middle of a renewal needs a new sign-in.
- A program that ends while a renewal runs loses the new tokens, so call `wait` first:

  ```text
  client, wait, err := clientFor(oauth, store)
  // ... use the client, then before the program ends:
  if err := wait(); err != nil {
      log.Printf("the token was not renewed, sign in again: %v", err)
  }
  ```

```go
// tokenStore is your storage of the tokens, shared by every process that uses them.
type tokenStore interface {
	Lock() (unlock func(), err error) // a lock that holds across processes: a file or database lock
	Load() (*traderspost.TokenSet, error)
	Save(tokens *traderspost.TokenSet) error
}

// clientFor is a client whose token is renewed when it expires. Call wait before the program ends (log.Fatal and os.Exit run no
// deferred call): it waits for a renewal under way and answers why it failed.
func clientFor(oauth *traderspost.OAuth, store tokenStore, options ...traderspost.Option) (client *traderspost.Client, wait func() error, err error) {
	type renewal struct {
		done  chan struct{} // closed when the renewal has ended
		token string
		err   error
	}
	var (
		mu      sync.Mutex
		running *renewal // the renewal under way, nil when none is
		tokens  *traderspost.TokenSet
		unsaved *traderspost.TokenSet // renewed here, but the store did not take them
		failed  string                // the refresh token this process must never send again
	)
	renew := func(ctx context.Context) (*traderspost.TokenSet, error) {
		unlock, err := store.Lock()
		if err != nil {
			return nil, err
		}
		defer unlock()
		stored, err := store.Load() // read again: another process may have renewed them
		if err != nil {
			return nil, err
		}
		if unsaved != nil && stored.RefreshToken == "" {
			stored = unsaved
		}
		if !stored.Expired(time.Minute) {
			return stored, nil
		}
		token := stored.RefreshToken
		if token == "" || token == failed {
			return nil, errors.New("sign in again: there is no refresh token that is safe to send")
		}
		// Not in the store while it is sent: whoever sends it a second time revokes the grant, its access tokens too.
		without := *stored
		without.RefreshToken = ""
		if err := store.Save(&without); err != nil {
			return nil, err
		}
		unsaved = nil
		next, err := oauth.Refresh(ctx, traderspost.RefreshParams{RefreshToken: token})
		if err != nil {
			failed = token
			if saveErr := store.Save(stored); saveErr != nil {
				log.Printf("the refresh token is not put back, sign in again: %v", saveErr)
			}
			return nil, err
		}
		if err := store.Save(next); err != nil {
			log.Printf("the new tokens are not stored: %v", err)
			unsaved = next
		}
		return next, nil
	}
	provider := func(ctx context.Context) (string, error) {
		mu.Lock()
		if tokens != nil && !tokens.Expired(time.Minute) {
			defer mu.Unlock()
			return tokens.AccessToken, nil
		}
		if running == nil {
			running = &renewal{done: make(chan struct{})}
			go func(this *renewal) {
				// Not the call's context: the server may have rotated the token when the call gives up, and the answer must
				// still be kept. The timeout of the OAuth HTTP client (30 seconds by default) ends the request.
				next, err := renew(context.WithoutCancel(ctx))
				mu.Lock()
				defer mu.Unlock()
				if err == nil {
					tokens, this.token = next, next.AccessToken
				}
				running, this.err = nil, err
				close(this.done)
			}(running)
		}
		waiting := running
		mu.Unlock()
		select {
		case <-waiting.done:
			return waiting.token, waiting.err
		case <-ctx.Done(): // this call is not sent, the renewal goes on
			return "", ctx.Err()
		}
	}
	wait = func() error {
		mu.Lock()
		waiting := running
		mu.Unlock()
		if waiting == nil {
			return nil
		}
		<-waiting.done
		return waiting.err
	}
	client, err = traderspost.NewClient(append(options, traderspost.WithTokenProvider(provider))...)
	return client, wait, err
}
```

A provider that fails or returns an empty token fails the call with `ErrConfiguration` before anything is sent, with its error as the
cause, so a write is never of unknown outcome because of it. A stream that has never connected ends with that error; once it has
connected, a reconnect or a renewal asks the provider again after its back-off.

**A private certificate authority.** `OAuthConfig.CABundle` is the path of a PEM file, as `WithCABundle` of the client:
`traderspost.OAuthConfig{ClientID: id, BaseURL: url, CABundle: "ca.pem"}`.

## Quick start

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/TradersPost/traderspost-go-sdk"
)

func main() {
	client, err := traderspost.NewClient() // reads the token from TRADERSPOST_TOKEN
	if err != nil {
		log.Fatal(err)
	}

	strategies, err := client.Strategies.List(context.Background(), &traderspost.ListStrategiesParams{Owned: traderspost.Ptr(true)})
	if err != nil {
		log.Fatal(err)
	}
	for _, strategy := range strategies.Data {
		fmt.Println(strategy.Name)
	}
}
```

[`examples/quickstart/main.go`](examples/quickstart/main.go) is this snippet, and CI compiles it.

## The client

`traderspost.Client` is the entry point. It has one field per group of the API (`Account`, `Brokers`, `ConnectionAccounts`, `Connections`, `Options`, `Orders`, `Positions`, `Quotes`, `Signals`, `Strategies`, `Streaming`, `Subscriptions`, `Tickers` and `Trades`) with one method per operation, named for what it does: the name the `tp` command line gives the operation.

A call takes a context, the identifiers of the path, the required query parameters, the body when the operation has one,
and last a pointer to the optional parameters, which may be `nil`; it answers a model of the package and an error. The body is always
the argument after the identifiers: a value when the operation needs one (`Create`), a pointer when it may be left out (`Update`,
`Streaming.Open`): `nil` sends `{}`. Set an optional parameter with `traderspost.Ptr`.

```go
account, err := client.Account.Get(ctx)
strategies, err := client.Strategies.List(ctx, &traderspost.ListStrategiesParams{Owned: traderspost.Ptr(true)})
order, err := client.Orders.Create(ctx, accountID, traderspost.CreateOrderInput{Symbol: "AAPL", Side: traderspost.OrderSideBuy, OrderType: traderspost.OrderTypeMarket, Quantity: traderspost.Ptr(traderspost.Decimal("10"))}, nil)
```

The models are plain structs defined in the package itself, so `go doc traderspost.Order`, `go doc traderspost.CreateOrderInput` and your editor show every field with its description. The values of an enumeration are constants named after the type (`OrderSideBuy`, `TradingModePaper`, `OrderStatusFilterOpen`). Every field of the client is an interface (`traderspost.StrategiesAPI`, ...), so a test can assign its own implementation ([Testing your code](#testing-your-code)).

## Configuration

`traderspost.NewClient(options...)` takes functional options and answers `(*Client, error)`. It fails at construction when there
is no token, so a missing token is never sent as an empty bearer.

| Option | Default | |
|---|---|---|
| `WithToken(token)` | `$TRADERSPOST_TOKEN` | The personal API token or OAuth access token. |
| `WithTokenProvider(f)` | none | In place of `WithToken`, never with it: `f(ctx)` returns the access token to send now. It is asked before every request and every streaming session. The timeout does not cover a provider that blocks without watching `ctx`. |
| `WithBaseURL(url)` | `https://api.traderspost.io` | Another server (a mock, a proxy, staging). |
| `WithTimeout(d)` | 30 seconds | How long one request may take, from sending the request to reading the whole answer. `0` leaves the context of the call as the only limit. |
| `WithHTTPClient(c)` | a new `http.Client` | Your `*http.Client` (transport, proxy, cookie jar). It is copied, not changed; the timeout and the Idempotency-Key wrap its transport. A redirect is never followed, whatever its policy. Its transport must not retry: the error, its `Retryable` and `OutcomeUnknown` describe one attempt, so an order an earlier attempt delivered could be called not sent. |
| `WithGatewayURL(url)` | the address the streaming session names | Another stream gateway for the streams of the client. |
| `WithCABundle(path)` | the system's authorities | Also trusts the CA of a PEM file, for the REST calls and the stream sockets. It copies the client's `*http.Client` transport, which must be an `*http.Transport` (the default is); with another transport, or a file that holds no certificate, `NewClient` answers `ErrConfiguration`. |
| `WithUserAgentSuffix(s)` | none | Your application's name, added to the User-Agent (`traderspost-go/<version> my-bot/2.0`). |

```go
client, err := traderspost.NewClient(
	traderspost.WithToken(os.Getenv("MY_TOKEN")),
	traderspost.WithTimeout(10*time.Second),
	traderspost.WithUserAgentSuffix("my-bot/2.0"),
)
```

The same in every SDK:

- **Token.** Pass it as `WithToken(token)`, or set `TRADERSPOST_TOKEN`; [Authentication](#authentication) says what happens with neither.
- **Production by default.** The client calls `https://api.traderspost.io` unless you set `WithBaseURL(url)`; [Another environment](#another-environment-development-and-testing) shows the options and the opt-in helper that read an address.
- **Gateway.** `WithGatewayURL(url)` moves the streams only (a path on it, such as a proxy at `/tp`, is kept in front of the stream path); left out, a stream connects to the address its streaming session names. The ticket is sent to that host: name only one you trust.
- **Timeout.** 30 seconds by default, for the headers and the body of one request.
- **Sharing.** The client is safe for concurrent use: make one and share it. There is nothing to close.

## Types

Requests and answers are typed models. In every SDK ids are strings (a broker's order id is not a UUID: pass a model's `id` back as it
is), decimal amounts such as prices and quantities are strings in the answers, so no digit is lost, and a value the API adds to an enum
later never fails reading an answer ([Versioning](#versioning)). How a request writes a decimal is under [Decimals](#decimals). Go spells the rest as follows.

Models are plain structs. Every parameter that takes a record id takes a `string`, and so does the `Id` of a model: pass it back as it is.

### Optional fields and `null`

An optional field is a pointer (`Quantity *Decimal` on an input, `*string` on an answer): `nil` leaves it out of a request, and is what you read when the
API left it out or answered `null`. A required field is a value, and a field that is required but may be `null` (`Pagination.NextCursor`) is a pointer
that is `nil` for `null`. Fields of a body you leave unset are left out of the request, never sent as `null` or `false`. To send an explicit `null` for an optional nullable field of a request (to clear a value), call the field's setter on the body:
`input.SetStrategyIdNull()`; a value in the field wins over it. Besides the standard library the package depends only on `github.com/coder/websocket`, for the streams.

## Another environment (development and testing)

A client talks to production unless you say otherwise ([Authentication](#authentication)). Pointing it elsewhere is always explicit, in one of
three ways, and the SDK never reads an address from the environment on its own.

1. **Options**: `WithBaseURL(url)` for the API and `WithGatewayURL(url)` for the stream gateway (see [Configuration](#configuration)).
2. **The opt-in helper** `NewClientFromEnv` reads `TRADERSPOST_TOKEN`, `TRADERSPOST_BASE_URL` and `TRADERSPOST_GATEWAY_URL`, and nothing else, when you call it. An option you pass still wins. An empty variable counts as unset. It is for development, tests and the CI of your own app; a customer-facing app uses `NewClient`.
3. **A private certificate authority** (a development stack with its own CA): `WithCABundle(path)` trusts the CA of a PEM file besides the system's, for the REST calls and for the sockets of the streams made from `client.Streaming`. (Go reads `SSL_CERT_FILE` on Linux only, so nothing relies on it. With your own `http.Client` in `WithHTTPClient`, trust the CA in its transport and give the same client to `WithStreamHTTPClient`.)

Trust the CA rather than turning certificate verification off: the token travels in every request.

```go
// 1. Options (a path on either address is kept as a prefix of the paths)
client, err := traderspost.NewClient(
	traderspost.WithBaseURL("https://api.dev.example:8443"),
	traderspost.WithGatewayURL("wss://stream.dev.example:8443"),
	traderspost.WithCABundle("/etc/dev-ca.pem"),
)

// 2. The environment, when you ask for it
client, err = traderspost.NewClientFromEnv(traderspost.WithCABundle("/etc/dev-ca.pem"))
```

[`examples/another-environment/main.go`](examples/another-environment/main.go) is this as a program; CI compiles it.

## Pagination

A list call answers one page: `Data` holds the items and `Pagination.NextCursor` the cursor of the next page. To walk every item without handling cursors, use `ListAll`, an iterator (`iter.Seq2`) over every item of every page, which follows `next_cursor` for you. It requests a page only when the loop needs one, so you can stop early and the requests stop with you: nothing is read ahead, and no helper collects everything (each page is one request, so you decide how many to make). It keeps the filters you set, `limit` sets the size of a page, and the walk ends when the API says there is no next page or a page repeats its cursor. The loop ends at the first error, which it yields. Quotes and the expirations and strikes of options are not paged, so there is no next page to ask for: a call quotes at most 25 symbols, and strikes are the 12 rows nearest the current price unless you ask for more (200 at most).

```go
for strategy, err := range client.Strategies.ListAll(ctx, &traderspost.ListStrategiesParams{Limit: traderspost.Ptr(int32(100))}) {
	if err != nil {
		return err
	}
	fmt.Println(strategy.Name)
}
```

A `Cursor` in the parameters starts the walk after that page, and stopping the loop (`break`) stops the requests.

## Per-call options

The options of a call apply to that call only; the client is untouched.

Every method takes call options (`traderspost.CallOption`) as its last arguments; a call without them is unchanged.

| Option | Meaning |
|---|---|
| `WithTimeout(d)` | This call's deadline, for the headers **and** the body, instead of the client's. It is also an option of `NewClient`, the default of every call. |
| `WithIdempotencyKey(key)` | A write only: the key this call is sent with, instead of the random one. A read or a preview given one is an invalid-argument error, since a key means nothing there. It wins over `IdempotencyKey` in the params. The same refusal (`ErrInvalidArgument`) applies to `IdempotencyKey` in the params of a preview. |
| `WithHeaders(h)` | Extra request headers for this call (a trace id). `Authorization`, `Content-Type`, `Accept`, `User-Agent` and `Idempotency-Key` are the SDK's (add to the User-Agent with the client's own option): naming one is an invalid-argument error, and nothing is sent. The refusal is an `*Error` of kind `ErrInvalidArgument`. |
| `WithOnResponse(f)` | A callback that receives the status, the headers and the request id of the final answer, an error answer included. It receives a `ResponseInfo` (`StatusCode`, `RequestID`, ...). |
| Cancelling: the `context` | Cancelling a call is cancelling its context. |

```go
traceID := "trace-1"
order, err := client.Orders.Create(ctx, accountID, traderspost.CreateOrderInput{Symbol: "AAPL", Side: traderspost.OrderSideBuy, OrderType: traderspost.OrderTypeMarket}, nil,
	traderspost.WithTimeout(5*time.Second),
	traderspost.WithHeaders(http.Header{"X-Trace-Id": {traceID}}),
	traderspost.WithOnResponse(func(info traderspost.ResponseInfo) { log.Println(info.StatusCode, info.RequestID) }),
)
```

`ListAll` passes the options to every page request. There is no per-call retry option: the SDK never retries.

A small interface of your own for a fake (`Get(ctx context.Context, opts ...traderspost.CallOption) (...)`) takes the options too.

## Dry runs

An operation that changes something and can be previewed comes as two methods: `Enable` does it and answers what
it came to, and `PreviewEnable` sends the same request as a dry run (`dry_run=true`), changes **nothing** and answers
what the call would do. The API wraps a dry run as `{dry_run, result, preview}`; the SDK takes the member out for you, so a preview
is a model of its own (such as `StrategyTogglePreview`), never an envelope you have to take apart. A preview needs the same scopes
as the write. It changes nothing, so it takes no idempotency key.

```go
preview, err := client.Strategies.PreviewEnable(ctx, id, nil)
for _, strategy := range preview.WouldChange {
	fmt.Println("would enable", strategy.Name)
}
enabled, err := client.Strategies.Enable(ctx, id, nil)
```

[`examples/dry-run-order/main.go`](examples/dry-run-order/main.go) previews an order; CI compiles it.

A preview takes the same parameters as the write, but `IdempotencyKey` and `WithIdempotencyKey` are refused on it with `ErrInvalidArgument` (a dry run sends no key).

## Errors

A failed call answers a `*traderspost.Error`. Get it with `errors.As`, or test its kind with `errors.Is` and the sentinels (`traderspost.ErrNotFound`, ...), or the helpers that do the same (`traderspost.IsNotFound(err)`, ...).

There is one kind for each status in the table below, and any other status has its own kind, so no refusal is lost. Connection, timeout, configuration and invalid-argument errors are not answers of the API: no whole answer arrived, or nothing was sent.

| Status | Kind (helper) | When |
|---|---|---|
| 400 | `ErrBadRequest` (`IsBadRequest(err)`) | the request is malformed (a cursor that is not one, a body that is not JSON) |
| 401 | `ErrAuthentication` (`IsAuthentication(err)`) | the token is missing, wrong, expired or revoked |
| 402 | `ErrPaymentRequired` (`IsPaymentRequired(err)`) | the plan does not include it |
| 403 | `ErrPermission` (`IsPermission(err)`) | the token lacks a scope (`RequiredScopes()` names them), or the account may not do this |
| 404 | `ErrNotFound` (`IsNotFound(err)`) | there is no such thing on this account |
| 409 | `ErrConflict` (`IsConflict(err)`) | the call conflicts with the state, or its `Idempotency-Key` is in use by a call still running (`idempotency_in_progress`) |
| 422 | `ErrValidation` (`IsValidation(err)`) | a value is refused: `FieldErrors()` lists each field and why; the list is empty when the whole request is refused (`order_refused`, `idempotency_key_reused`), so switch on the code |
| 429 | `ErrRateLimit` (`IsRateLimit(err)`) | too many requests; `RetryAfter` says how long the API asks to wait |
| 5xx | `ErrServer` (`IsServer(err)`) | the API or a broker behind it failed |
| any other (405, 410, 413, ...) | `ErrRequest` | a refusal without a kind of its own |
| 2xx | `ErrDecode` | the answer cannot be read as what the operation documents |
| none | `ErrConnection` (`IsConnection(err)`; a cancelled context too) | no whole answer arrived: refused, reset, cut off, DNS, TLS |
| none | `ErrTimeout` (`IsTimeout(err)`) | the deadline passed, before the headers or while the body was read |
| none | `ErrConfiguration` | the client was built without a token, or with an option that cannot work: nothing was sent |
| none | `ErrInvalidArgument` | an argument the client refuses before sending it: nothing was sent |

```go
account, err := client.Account.Get(ctx)
if err != nil {
	var apiErr *traderspost.Error
	switch {
	case traderspost.IsAuthentication(err):
		log.Fatal("the token is wrong or revoked")
	case traderspost.IsRateLimit(err):
		errors.As(err, &apiErr)
		log.Printf("try again in %s (request %s)", apiErr.RetryAfter, apiErr.RequestID)
	case traderspost.IsValidation(err):
		errors.As(err, &apiErr)
		for _, field := range apiErr.FieldErrors() {
			log.Printf("%s: %s", field.Field, field.Message)
		}
	case traderspost.IsNotFound(err):
		log.Print("no such thing")
	default:
		log.Fatal(err)
	}
}
```

What an error holds (the status, the headers, the body and the problem only when the API answered):

| Member | Holds |
|---|---|
| `StatusCode` | the HTTP status (`0` when there was no answer) |
| `Code` | the API's stable problem code (`not_found`, `validation_failed`, `rate_limited`, ...): switch on it, not on the message |
| `Message` | what happened in a sentence: the problem's `detail`, else its `title`. It never holds a header or a body. |
| `Problem` | the parsed `application/problem+json` body |
| `RequestID` | the id to quote to TradersPost support (the problem's, else the `X-Request-Id` header) |
| `RetryAfter` | how long the API asked to wait, from `Retry-After` as seconds or as an HTTP date (a `time.Duration`; `0` when the API did not ask) |
| `Header` | all the headers of the answer |
| `Body` | the body of the answer, not parsed |
| `IdempotencyKey` | for a write, the `Idempotency-Key` it was sent with (yours, or the one the SDK made), also when no whole answer came; empty for a read |
| `Retryable()` | advice: whether sending the same call again is safe (below) |
| `OutcomeUnknown()` | whether a write may have been applied (below) |

`Problem` is a `*traderspost.Problem`, `nil` when the answer was not a problem; `Body` is the raw body as `[]byte`. `FieldErrors()` lists the fields of a 422 (`Field`, `Message`); `RequiredScopes()` the scopes a 403 says the token lacks. `Kind()` answers the kind, `IsRetryable(err)` and `IsOutcomeUnknown(err)` read the two flags of any error.

An error without an answer keeps its cause: `errors.Is(err, context.DeadlineExceeded)` works. When your own `Transport` (anything but an `*http.Transport`) raised the cause, `Error()` names its type and not its text, which may hold what the transport saw; `Unwrap` still answers it. A write whose transport fails is of unknown outcome, even if what it raised is an `*Error`. `ErrConfiguration` and `ErrInvalidArgument` are not an answer of the API: a client that cannot be made, a call refused before it was sent.


An error about a success answer keeps it in `Body`, except for an answer that holds a secret (`Strategies.GetWebhook`, `Strategies.RotateWebhook`, `Streaming.Open`): there `Body` is nil, the message says it was left out and `Unwrap` answers nothing. An `*OAuthError` never has the body. No error message repeats what a success answer held.

`retryable` is advice only: the SDK never retries a call, you decide. **`outcome_unknown`** is true only for a write that may have been applied and for which there is no definitive answer: a problem body that says `outcome_unknown: true` marks a write so on any status, a `4xx` included, as is a write answered `409` `idempotency_in_progress` (or a `409` whose body names no code), and a read and a preview never are; [Retries and idempotency](#retries-and-idempotency) says when, and what to do then.

## Retries and idempotency

**The SDK never retries a call: handle a failure yourself.** One call is one request: no repeat, no backoff, no sleeping on `Retry-After`, and no
option to turn retries on. Whether to repeat a call, when and how many times is yours to decide. A timeout, a `429`, a `5xx` or a lost connection
fails the call at once with an error (`Error`), and it holds what you need to decide (see [Errors](#errors)). A call without an answer (a timeout, a reset, a refused connection) has no status, and `errors.Is` and `Unwrap` reach its cause. A write answered `409` whose `code` cannot be read is of unknown outcome too. A repeated key of `RotateWebhook` is the exception to the first result being answered: the new URL is a secret and is not kept, so the call fails with the code `secret_not_replayed`. So does any answer to a rotation (not a dry run) without a URL. Read the URL with `GetWebhook`, and do not rotate again with a new key. A `Symbols` or `AssetClasses` filter that names nothing (an empty string, as joining an empty slice gives) is refused with `ErrInvalidArgument` before anything is sent: the API would refuse it with a `422`. The timeout covers
the whole answer, headers and body.

Every write (`POST`, `PUT`, `PATCH`, `DELETE`) carries an `Idempotency-Key`: a random UUID for each call, or yours (`traderspost.WithIdempotencyKey("my-key")` on the call, or `IdempotencyKey` in its params: `&traderspost.EnableStrategyParams{IdempotencyKey: traderspost.Ptr("my-key")}`; the option wins). The error of a
failed write names the key it was sent with (`Error.IdempotencyKey`). To repeat a write, send it again with the **same** key: the API answers the first
result if the call was applied and applies it once if not, so nothing is done twice. A new key is a new call. The API keeps a key for 24 hours and answers a
repeated key with the first result and the header `Idempotent-Replayed: true`. One answer is not repeated in full: the new URL of a rotated
strategy webhook is a secret, so a repeated key of that call says the rotation was applied and leaves the URL out, and the SDK reports it as an
error with the code `secret_not_replayed`. Read the URL with the get-webhook call (`GET /v1/strategies/{id}/webhook`); do not
rotate again with a new key, which replaces the URL again. A call that failed before anything was applied does not use its key up. When
the answer says the key is kept (`Idempotency-Key-Kept: true`) the call may have been applied: the same key is refused with a `409`
`idempotency_in_progress` until the first call is settled, so read the state first. A missed order is better than a duplicate one.

```go
order, err := client.Orders.Create(ctx, accountID, *input, nil)
var apiErr *traderspost.Error
if errors.As(err, &apiErr) && apiErr.Retryable() {
	// Retryable is true for a 429 (and for the other cases where repeating is safe). RetryAfter is 0 when the API did not say.
	time.Sleep(apiErr.RetryAfter)
	// The same key: if the first call was applied after all, this answers its result, and it is never a second order.
	order, err = client.Orders.Create(ctx, accountID, *input, nil, traderspost.WithIdempotencyKey(apiErr.IdempotencyKey))
}
```

`Retryable()` (and `traderspost.IsRetryable(err)`) is **advice only**, and the SDK never acts on it. It is true only where repeating the same call (a write: with the same idempotency key)
is safe:

- A read: after a `429`, `502`, `503` or `504`, and when no whole answer came (a timeout included).
- A write: only after a `429`, after a `503` that carries `Retry-After` and does not say `outcome_unknown` or `Idempotency-Key-Kept: true`, and after a
  connection that failed before the request was sent (host not found, connection refused).
- A write that reaches a broker (placing, modifying or cancelling an order, cancelling all orders, closing a position, closing all positions, and the
  previews of them): only after a `429` (the API's own rate limit, nothing reached the broker) or a connection that failed before the request was sent,
  never after a `503`.
- It is false for a write after a bare `502`, `503` or `504`, a timeout, a lost connection or a body that stalled (it may have been applied: read the
  state, then decide), and for every other `4xx`.

`OutcomeUnknown()` (and `traderspost.IsOutcomeUnknown(err)`) is true only for a **write** that may have been applied, with no definitive answer. A problem body that says
`outcome_unknown: true`, or an answer with `Idempotency-Key-Kept: true`, marks a write unknown on **any** status, a `422` or a `500` included. It is also true for a write after a timeout, a lost connection or a
stalled body once the request was sent, a success answer that cannot be read, a `408`, or a bare `502`, `503` or `504` (a `503` without `Retry-After`); a `500` or any other `5xx` never counts on its own for a write that does not reach a broker. For a write
that reaches a broker (the list above) any `5xx` (`500`, `502`, `503` with or without `Retry-After`, `504`) and a `408` leave the outcome unknown,
whatever `Retry-After` or the body say: the API cannot tell whether the order reached the broker. A `5xx` whose
compressed body cannot be read leaves any write of unknown outcome, also with `Retry-After`: the unread body may have said so. It is never true for a read or a preview (a dry run
changes nothing), whatever the answer says, nor for a failure before the request was sent, nor for a `429` or another `4xx` whose body and headers do not say it
(one exception, below), and never together with the advice to retry. **When the
outcome is unknown the call may have been applied: read the state, or repeat it with the same idempotency key; never repeat it with a new key.**

The exception is a write answered `409` `idempotency_in_progress`, or a `409` whose body names no code: its outcome is unknown too, because the answer does not say whether the first
call was applied. That code comes when a key is used again while the first call is still running (also when the HTTP library underneath sent the same request
a second time over a connection that had died), or when the key was kept by a call that may have been applied. With `Retry-After` the first call is
still running: wait that long and send the same request with the same key. Without `Retry-After` the same key is not run again: read the state, and
only if the change did not happen send it with a new key.

The timeout (`WithTimeout`, 30 seconds by default) covers the answer and its body together. A cancelled context is never retryable. An error you build with `traderspost.NewError` (for a test double) is
retryable for a `429` only.

## The HTTP answer

A call answers the model, not the HTTP response. To read how the API answered (the status, the headers such as the rate limit, the request id to quote when you ask for help, and whether a repeated write was answered from its saved result by its `Idempotency-Key`), hand the call a context made by `CaptureResponse`:

```go
var info traderspost.ResponseInfo
order, err := client.Orders.Create(traderspost.CaptureResponse(ctx, &info), accountID, *input, nil)
fmt.Println(info.RequestID, info.Replayed, info.RateLimitRemaining)
```

`ResponseInfo` holds `StatusCode`, `Header`, `RequestID`, `Replayed` and `RateLimitLimit`, `RateLimitRemaining`, `RateLimitReset` (`-1` when the answer has none). It is filled for failed calls too, and by the last page of a `ListAll`.

A call that fails gives you an error that carries the status, the headers and the request id (see Errors).

## Decimals

Money, quantities and prices are decimal strings on the wire and stay strings in every answer, so no digit is rounded or lost (`"190.45"`). The API takes a plain decimal in a request: digits, an optional minus sign and a fraction, no exponent. A request takes `traderspost.Decimal`, a string type, and there is no constructor from a float. `ParseDecimal(text)` checks one early and writes a negative zero as zero; a `Decimal` that is not a plain decimal makes the call fail with `ErrInvalidArgument` before anything is sent.

Do not build an amount from a binary float: `0.1 + 0.2` is not `0.3`.

```go
quantity, err := traderspost.ParseDecimal("10.5")
if err != nil {
	return err
}
input := traderspost.CreateOrderInput{Symbol: "AAPL", Side: traderspost.OrderSideBuy, OrderType: traderspost.OrderTypeMarket, Quantity: &quantity}
```

## Streaming

Streaming gives you real-time **quotes, orders and positions** over WebSockets, as typed messages. It speaks the protocol of the
[streaming guide](https://docs.traderspost.io/docs/developer-resources/public-api-streaming), and a stream only reads: it never places,
changes or cancels an order. Decimals are strings, as everywhere in the SDK.

The API has two endpoints, one for market data and one for trading, and the token needs the scope of each one you use:

| Endpoint | Carries | Scope |
|---|---|---|
| market | `quotes` | `stream:market` |
| trading | `orders` and `positions` | `stream:trading` |

A **session** (`POST /v1/streaming/sessions`) lists the endpoints your token may use with one single-use **ticket** for each, the
`accounts` it can carry (with the `channels` each may receive) and the `limits` of your plan. The SDK opens a session for every connection,
connects each socket with its ticket, subscribes, and opens only the sockets your subscriptions need: quotes use the market endpoint,
orders and positions the trading endpoint. A plan allows a few connections for each endpoint (the `limits` of the session say how many), and
a newer connection beyond that closes the oldest with `4409`.

`NewStream` keeps one WebSocket on one endpoint connected: quotes on `traderspost.MarketStream`, orders and positions on
`traderspost.TradingStream`. Run one stream for each endpoint you use; they are independent. Messages arrive through a range-over-func iterator,
in order, across reconnects.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"

	"github.com/TradersPost/traderspost-go-sdk"
)

func main() {
	client, err := traderspost.NewClient() // reads the token from TRADERSPOST_TOKEN
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// One stream is one socket on one endpoint: quotes on the market endpoint (run a second stream on traderspost.TradingStream for orders and positions).
	stream := traderspost.NewStream(client.Streaming, traderspost.MarketStream,
		traderspost.WithStreamSubscription(traderspost.QuoteSubscription("AAPL", "BTC-USD")))
	defer stream.Close()

	for message, err := range stream.Messages(ctx) {
		if err != nil {
			log.Fatal(err) // the stream ended for a reason a reconnect cannot fix
		}
		switch m := message.(type) {
		case *traderspost.QuoteMessage:
			fmt.Println(m.Data.Symbol, m.Data.Bid, m.Data.Ask) // decimals are strings
		case *traderspost.ReconnectingMessage:
			fmt.Println("reconnecting in", m.Wait, "after", m.Reason) // the client resubscribes by itself
		case *traderspost.EndedMessage:
			fmt.Println("the stream ended:", m.Reason) // make a new stream with NewStream to run again
		}
	}
}
```

[`examples/stream-quotes/main.go`](examples/stream-quotes/main.go) is this program, and CI compiles it. Orders and positions come on the trading endpoint (scope `stream:trading`), with a snapshot first:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"

	"github.com/TradersPost/traderspost-go-sdk"
)

func main() {
	client, err := traderspost.NewClient() // reads the token from TRADERSPOST_TOKEN
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// Orders and positions come on the trading endpoint (scope stream:trading), with a snapshot first.
	stream := traderspost.NewStream(client.Streaming, traderspost.TradingStream,
		traderspost.WithStreamSubscription(traderspost.TradingSubscription()))
	defer stream.Close()

	for message, err := range stream.Messages(ctx) {
		if err != nil {
			log.Fatal(err) // the stream ended for a reason a reconnect cannot fix (access removed, protocol error)
		}
		switch m := message.(type) {
		case *traderspost.SnapshotMessage:
			// The full state of the account: replace what you hold with it.
			fmt.Println("snapshot of", m.Stream, "with", len(m.Orders), "orders and", len(m.Positions), "positions")
		case *traderspost.OrderMessage:
			fmt.Println(m.Event, m.Data.Symbol, m.Data.Status, m.Data.FilledQuantity)
		case *traderspost.PositionMessage:
			fmt.Println("position", m.Data.Symbol, m.Data.Quantity)
		case *traderspost.ReconnectingMessage:
			fmt.Println("reconnecting in", m.Wait, "after", m.Reason) // the client resubscribes by itself
		}
	}
}
```

[`examples/stream-orders/main.go`](examples/stream-orders/main.go) is this one. A `*SnapshotMessage` is the full state of the orders or the positions of an account: replace what you hold with it.

Messages are typed (`*QuoteMessage`, `*OrderMessage`, `*PositionMessage`, `*SnapshotMessage`, `*AccountStatusMessage`, ...), decimals stay strings, and every message keeps its JSON in `Raw()`. A type or field this version does not know never ends a stream: it arrives as `*UnknownMessage`. Enumerations keep a value they do not know.

An `*OrderMessage` carries what happened in `Event` (`traderspost.OrderEventFilled`, ...), the whole order in `Data` (a `traderspost.Order`) and, for a fill, the fill in `Fill` (`*traderspost.StreamFill`: `Quantity`, `Price`, `ExecutionID`). A `*PositionMessage` carries a `traderspost.PositionChange` in `Data` (`Symbol`, `Side`, `Quantity`, `Closed`, and `AverageEntryPrice`, a `*string` that is nil when the broker does not report it); a `*SnapshotMessage` holds full `traderspost.Position` values in `Positions` and orders in `Orders`. The account of an order, position or snapshot is on the message itself (`m.ConnectionAccountID`, `m.Mode`, `m.BrokerSlug`); a quote has it in `m.Source`.

`client.Streaming.Open(ctx, nil)` opens a session by itself; you never call it for a stream.
### Subscriptions

A subscription names what to watch:

- `quotes` take `symbols`, and optionally `MinInterval`: at most one quote of a symbol in that many milliseconds (the latest one).
- `orders` and `positions` take the `accounts` to follow, and can be narrowed by asset class and, for orders, by event.
- `accounts` is `"all"` (the default, accounts added later included) or a list of connection account ids.
- `sources` are TradersPost's own market data feeds (`massive`, `traderspost`: the `hello` lists them) for `quotes`. They are not accounts,
  they need no account at all, and naming only `sources` leaves `accounts` out.

Every subscription is sent again after each reconnect, so you subscribe once. A subscription over the limits of your plan is refused.

The gateway limits how fast commands may arrive, so the SDK paces what it sends: more than 15 subscriptions take a moment to start (100
take about 11 seconds), and so they do again after a reconnect. Those already accepted deliver meanwhile.

`traderspost.QuoteSubscription(symbols...)` builds a quotes subscription and `traderspost.TradingSubscription()` one for orders and positions; `WithStreamSubscription` gives one to `NewStream`, and `stream.Subscribe(...)` adds one to a running stream (it is sent again after every reconnect) and returns an id. `stream.Unsubscribe(id)` withdraws it: it sends `unsubscribe` with the gateway's `subscription_id`, and the subscription is not sent again after a reconnect. It answers false for an id it does not know or that was withdrawn already. Set `StreamSubscription.ID` to name a subscription yourself; the id is what the `*SubscribedMessage` carries as `ID`.

```go
id := stream.Subscribe(traderspost.QuoteSubscription("MSFT"))
// later
stream.Unsubscribe(id)
```

### TradersPost Paper accounts

A TradersPost Paper account is an account like any other, and it **streams quotes only**: its `channels` are `["quotes"]`, there is no
orders or positions stream for it, and naming it for them is refused by the gateway with `insufficient_scope`. A token whose only streamable
account is a Paper account (with `stream:market`) therefore gets a **market-only session**: the market endpoint, no trading endpoint. Its
quotes arrive tagged with the Paper account's id, for `accounts` `"all"` or for its id. `sources` stay available to name TradersPost's own
feeds. For orders and positions, stream a broker account that carries them (a broker's own paper account works), or poll the REST API
for the Paper account.

A subscription to orders or positions on a session with no trading endpoint (the token lacks `stream:trading`, or none of its accounts
carries orders and positions) is never retried: the stream ends at once, without connecting, with an error that says the session has no
trading endpoint. A token with only `stream:trading` and no account that streams orders or positions has no session at all: the API
answers `422` `no_streamable_accounts`.

Subscribe to a Paper account's quotes with no `Accounts` (every account, the default) or by naming its id in `Accounts`; each quote is tagged with the Paper account's id, and `Accounts` lists it with `Channels` `["quotes"]` in the session. TradersPost's own feeds (`HelloMessage.Sources`: `massive`, `traderspost`) stay available by name, and naming only `Sources` leaves the accounts empty:

```go
subscription := traderspost.QuoteSubscription("AAPL")
subscription.Sources = []string{"massive"}
stream := traderspost.NewStream(client.Streaming, traderspost.MarketStream, traderspost.WithStreamSubscription(subscription))
```

A quote from a source has `m.Source.Source` set and no account. A `traderspost.TradingStream` on a session without a trading endpoint ends at once with `ErrStreamEndpointUnavailable` (`StreamReasonNoScope`), without connecting. For a Paper account's orders and positions, poll `client.Orders.List` and `client.Positions.List`.

### Staying connected

You read messages; the stream does the rest, for each socket on its own:

- **A new session for every connection**, because a ticket works once. It connects with the subprotocol `traderspost.v1` and the ticket,
  waits for `hello`, and subscribes. The market and the trading socket that connect together share one session request (it holds a ticket
  for each endpoint); a reconnect always opens a session of its own.
- **It notices a dead connection**: a `ping` every 20 seconds, and 60 seconds with nothing received end the socket and reconnect.
- **It renews the session** (about 15 minutes long) with `reauthorize` three minutes before it ends, using a new session's ticket, without
  dropping the socket. A renewal that fails is not asked again at once: the socket ends with its session and the reconnect opens the next.
- **It reconnects with a back-off**: before attempt `n` it waits `min(30 s, 1 s * 2^n)` plus up to a second of jitter, and starts again
  from the first wait only after a connection stayed up for 30 seconds. It never waits less than one second, even after a clean
  close, a `goodbye` of 0 ms or a `Retry-After` of 0, so a server that closes at once cannot make a tight loop. `goodbye.reconnect_after_ms`
  (with jitter) and the `Retry-After` of a refused session or handshake (seconds or a date, honored in full up to an hour) can only make the
  wait longer. Closing the stream ends a wait at once.
- **It tells you what it does**: every SDK reports a reconnect in its own messages, so a stream that cannot connect is never silent.

Delivery is at most once and there is no replay. After every reconnect the trading stream begins with new **snapshots** of orders and
positions: replace what you hold with a snapshot, do not merge it (a large state arrives in chunks that share a `seq`). Quotes have no
snapshots: the next quote replaces the last. Each order and position event carries a `seq` that rises by one for each account and stream,
so a `seq` that skips means you missed something: ask for new snapshots.

The stream reports its own state in the same iterator, as four messages made by the client (their `Raw()` is nil):

| Message | When | Members |
|---|---|---|
| `*ConnectingMessage` | A connection is about to be opened | `Attempt`: 1 for the first, counting up while connections fail |
| `*ConnectedMessage` | After the `hello` of a connection | `Endpoint`, `SessionID`, `Reconnected` (false for the first connection of the stream) |
| `*ReconnectingMessage` | A connection ended and the stream will connect again | `Attempt`, `Wait`, `Reason`, `Code` (the close code, 0 for none), `Err` |
| `*EndedMessage` | Last message: the stream ended and will not reconnect | `Reason`, `Err` (the error `Messages` yields next; nil after `Close`) |

`Reason` is a `traderspost.StreamReason`, so you never parse the text of the WebSocket library: `StreamReasonSlowConsumer` (`4509`), `StreamReasonRestart` (`4503`), `StreamReasonRateLimited` (`4429`), `StreamReasonServerError` (`4500`), `StreamReasonSessionEnded` (`4401`), `StreamReasonTicketUsed` (`4408`), `StreamReasonServerClosed`, `StreamReasonConnectionLost`, `StreamReasonHandshakeRefused`, `StreamReasonSilent`, `StreamReasonSessionFailed` and the reasons a stream ends for (below). `Err` of a connection is a `*traderspost.StreamEndError` with `Reason`, `Code` and `HTTPStatus`; its message names those and never holds the text of the library, which `Unwrap` returns for a log. After a `*ConnectedMessage` with `Reconnected` true, replace what you hold with the snapshots that follow.

The session request is shared when the market and the trading stream of one client connect within 10 s: the second takes the ticket the first left, if it has more than 10 s left and the session says when it ends (a session without an expiry is never shared; a failed request is not kept). This needs `NewStream(client.Streaming, ...)`; your own `StreamSessions` makes one request per connection. The renewal (`reauthorize`) makes one more request per session, not sooner than half of what is left of it (and 10 s), and is not repeated when it fails.

A wait also ends at once when the context ends or `Close` is called. After a gap in orders or positions, the next `*SnapshotMessage` replaces what you hold.

### Close codes and refusals

| Close | Means | The stream |
|---|---|---|
| `4403` | access removed (a revoked token, a lost scope) | stops with an error, no retry |
| `4400` | protocol error | stops with an error, no retry |
| `4410` | idle: nothing subscribed, or no ping answered | reconnects while you have a subscription there; otherwise ends that endpoint (a new subscribe opens it again, unless it was the last one and the stream has ended) |
| `4409` | a newer connection of yours replaced this one | stops with an error (both endpoints, when one stream carries both), unless you ask to reconnect: two programs that share a token would otherwise replace each other for ever |
| any other (`1006`, `4401`, `4408`, `4429`, `4500`, `4503`, `4509`...) | the connection ended | reconnects with the back-off, new session |

A session the API refuses with any 4xx but 408 and 429 (a revoked token, a missing scope, streaming not enabled, no streamable account),
and a WebSocket handshake refused with such a 4xx, end the stream with that error: asking again gets the same answer. A 429, a 5xx, a
refused connection and a lost one are waited out and tried again. The one exception is a handshake refused with `401` (an expired or used
ticket): it gets one more try with a fresh session, a second `401` in a row ends the stream, and a connection that reached `hello` gives the
retry back.

A subscription the server refuses (an `error` in answer to a subscribe) ends the stream with that error when it leaves nothing to watch: no
accepted and no pending subscription. While another subscription is live, the refusal arrives as a message and the stream goes on. Either way the
error says which subscription was refused.

`4400` (`ErrStreamProtocol`) and `4403` (`ErrStreamAccessRemoved`) end the stream with that error and are not retried; `4410` (idle) reconnects while the stream has a subscription, and ends it with `ErrStreamIdle` when it has none; `4409` (`ErrStreamReplaced`) ends it too unless you pass `traderspost.StreamReconnectWhenReplaced()`. A session call that fails with any 4xx but 408 and 429, or a handshake with any 4xx but 408 and 429, ends the stream with that error; a 408, a 429, a 5xx, a lost connection and a session answer that cannot be read are waited out.

A stream **ends** when a reconnect cannot fix the cause. It gets an `*EndedMessage`, then `Messages` yields the error and stops:

| Reason | Error | Cause |
|---|---|---|
| `StreamReasonAccessRemoved` | `ErrStreamAccessRemoved` | Close code `4403`, or HTTP 401 or 403 on the handshake |
| `StreamReasonProtocolError` | `ErrStreamProtocol` | Close code `4400` |
| `StreamReasonIdle` | `ErrStreamIdle` | Close code `4410` with nothing subscribed. With a subscription the stream reconnects and subscribes again |
| `StreamReasonReplaced` | `ErrStreamReplaced` | Close code `4409`: another connection replaced this one. Pass `traderspost.StreamReconnectWhenReplaced()` to reconnect |
| `StreamReasonSubscriptionRefused` | `*StreamSubscriptionRefusedError` (`ErrStreamSubscriptionRefused`) | The gateway answered a subscribe with an error and no other subscription is accepted or waiting. While another one is, the refusal is only an `*ErrorMessage` |
| `StreamReasonNoScope` | `ErrStreamEndpointUnavailable` | The session has no endpoint of this kind: the token lacks its stream scope, or (trading) none of its accounts carries orders and positions |
| `StreamReasonSessionFailed` | the `*Error` of the session call | A 401, 403, 404 or 422 from `POST /v1/streaming/sessions` |
| `StreamReasonInvalidGateway` | `ErrStreamGatewayURL` | The address given to `WithStreamGatewayURL` is not usable |
| `StreamReasonInvalidTimings` | `ErrInvalidArgument` | A ping interval or silence limit given to `WithStreamTimings` is zero or less |
| `StreamReasonInvalidSubscription` | `ErrInvalidArgument` | A quotes subscription given to `WithStreamSubscription` has no symbol (`Subscribe` answers `""` for one) |
| `StreamReasonClosed` | none | You called `Close` |
| `StreamReasonCancelled` | the context's (`context.Canceled`, `context.DeadlineExceeded`) | The context ended |

**To restart an ended stream, make a new one.** A `Stream` is read once (`Messages` a second time yields `ErrStreamStarted`) and does not start again after it ended, so build a new one with `NewStream`, pass the subscriptions again (a `Subscribe` on an ended stream is never sent), and decide what to do first: for `StreamReasonAccessRemoved` and `StreamReasonNoScope` a new stream fails the same way until the token or its scopes change.

```go
func runTrading(ctx context.Context, client *traderspost.Client) error {
	for {
		stream := traderspost.NewStream(client.Streaming, traderspost.TradingStream, traderspost.WithStreamSubscription(traderspost.TradingSubscription()))
		var ended *traderspost.EndedMessage
		for message, err := range stream.Messages(ctx) {
			if err != nil {
				break // the error is ended.Err
			}
			if m, ok := message.(*traderspost.EndedMessage); ok {
				ended = m
			}
			// handle the other messages here
		}
		switch {
		case ctx.Err() != nil || ended == nil || ended.Reason == traderspost.StreamReasonClosed:
			return ctx.Err()
		case ended.Reason == traderspost.StreamReasonAccessRemoved || ended.Reason == traderspost.StreamReasonNoScope:
			return ended.Err // a new stream fails the same way until the token or its scopes change
		}
		time.Sleep(5 * time.Second) // the stream gave up for this reason: wait before trying a new one
	}
}
```

After `access.changed` takes an account away, the stream goes on with the accounts that are left, and after a reconnect it asks only for those. An account that comes back must be subscribed again.

### Slow readers

Quotes are conflated by design: you get the latest quote of a symbol, not every tick (ticks of one symbol within about 16 ms arrive as the
latest, and `MinInterval` paces them further). Between the socket and your code there is a bounded queue of 1024 messages.
Orders, positions and snapshots are never dropped silently. A reader that stays far behind is handled by the server, which sends only the latest quote
of each symbol and, at a backlog of about 2 MiB, closes the socket with `4509`; the stream reconnects and the snapshots bring you up to date.

At most 1024 messages wait for the consumer (`WithStreamQueueSize`). When the queue is full, the oldest waiting quote is dropped for the new message; orders, positions and snapshots are never dropped, the socket waits for the consumer instead. A stream that waits for the consumer sends no ping, so a consumer that takes nothing for long enough can be disconnected by the gateway; the stream then reconnects and subscribes again.

### Closing

Close the stream when you are done: it closes the sockets, ends every wait and releases its tasks or threads. Closing it twice
is safe. The SDK never writes a ticket or a token to an error message, a message or a log.

`Close` is idempotent and releases the socket and every goroutine. An ended stream is not started again: make a new one with `NewStream`.

### Another gateway and tests

`WithStreamGatewayURL("wss://relay.internal:8443")` points one stream at another gateway (a relay, a local one); on the client, `WithGatewayURL` does it for every stream of `client.Streaming`. The scheme and the host (and port) replace the session's, and a path on the gateway is kept in front of the stream path: a gateway at `https://proxy.example/tp` is reached at `/tp/stream/market` and `/tp/stream/trading`, so one address serves both endpoints. The SDK reads no environment variable for the address, so a stray one cannot send a ticket to another host; an address that is not a usable `ws`, `wss`, `http` or `https` one (or has a user, a query or a fragment) ends the stream with `ErrStreamGatewayURL`. Name only a gateway you trust: the ticket is sent to it.

For a private certificate authority, set `WithCABundle` on the client, which its streams use, or give the stream the same `http.Client` you gave the client, with `WithStreamHTTPClient(httpClient)` (see [Another environment](#another-environment-development-and-testing)). There is no switch to skip certificate verification. The offered subprotocol is `traderspost.v1`, with `Authorization: Bearer <ticket>`.

For tests, `WithStreamDialer`, `WithStreamClock`, `WithStreamTimings` and `WithStreamJitter` replace the socket, the time and the timings, and `StreamSessions` is the one-method interface `client.Streaming` satisfies. A test builds the errors and messages it needs without a network: `traderspost.NewError(404, "not_found", "No such strategy")` is a `*traderspost.Error` that `IsNotFound` and `errors.As` read, and the messages are plain structs (`&traderspost.OrderMessage{...}`).

### Profit and loss

The `position` messages of the stream do not carry profit and loss, and neither does `PositionChange` (`Symbol`, `AssetClass`, `Side`, `Quantity`, `Closed`, `AverageEntryPrice`). Work it out from the quotes: `(last - AverageEntryPrice) * Quantity * multiplier`.

- On the stream the quantity of a short is negative, so the formula holds for both sides. The `Quantity` of a REST position (`client.Positions.List`) is always positive: take the sign from its `Side`.
- The multiplier is what one unit of the quantity stands for: 1 for a share, usually 100 for an option contract, the point value for a future. The API does not give it.
- `AverageEntryPrice` is nil on a position change when the broker gives none; the positions snapshot has it.

`client.ConnectionAccounts.GetBrokerAccount` and `client.Positions.List` read what the broker reports now.

## Testing your code

Code that uses the SDK is tested without a network, at one of two levels:

- **Put a double in place of the client**, or of the one group of calls your code uses, and the test decides what each call answers.
- **Keep the real client and replace its transport**: `WithHTTPClient` with an `http.Client` whose `Transport` is your own `http.RoundTripper`. The SDK's own code (decoding, errors, `retryable`, `outcome_unknown`) then
  runs against the answers you script, and nothing leaves the process.

Whichever you use, a good test double never reaches the network (a test needs no real token: any non-empty string builds a client); answers the
calls the test scripted and fails on any other, so a test never reaches the network by accident; and can answer a call with a failure built the way the
SDK builds one (a status, a code, `retry after`, the `retryable` and `outcome_unknown` advice), so the code that handles a failure is tested too. The SDK never retries, so a scripted failure is one call: a test of your own retry counts the calls itself.

Every group is an interface and a field of `Client`, so a test replaces the groups the code under test uses, or the code takes a small
interface of its own that `client.Account` satisfies.

```go
// What the code needs of the client: a test passes a fake of it, the program passes client.Account.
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

func TestAccountName(t *testing.T) {
	name, err := accountName(context.Background(), fakeAccounts{})
	if err != nil || name != "Fake" {
		t.Fatalf("unexpected %q %v", name, err)
	}
}
```

To use a whole `Client` in a test, assign the groups: `&traderspost.Client{Account: fake}`, where `fake` embeds `traderspost.AccountAPI`
and overrides the methods the test calls. To test a failure, return `traderspost.NewError(http.StatusNotFound, "not_found", "No strategy with that id exists.")`;
set `RequestID`, `RetryAfter` or `Problem` on it when the code under test reads them.

To test against the real API, use a paper account and a token made with the **Paper trading** preset.

## Safe trading

- **Preview a write before you send it.** An operation that can be previewed has a `preview` twin that changes nothing and answers
  what the write would do (`PreviewCreate` next to `Create`); see [Dry runs](#dry-runs).
- **Send your own idempotency key on every order you may repeat.** Every write carries an `Idempotency-Key`: a random one the client
  makes, or yours (`traderspost.WithIdempotencyKey("signal-4711")` as a call option). The same key and the same request answer the first result and place nothing
  twice (the API keeps a key for 24 hours), so a program that restarts after an unknown outcome repeats the order with the key it
  used. A new call with a new key is a new order.
- **Decimal amounts (quantities, prices) are strings**, so nothing is rounded on the way; see [Decimals](#decimals).
- **Errors are `application/problem+json`** (RFC 9457) with a stable `code` (`Error.Code`): switch on it, never on
  the message.
- **Do not log webhook URLs or stream tickets.** The object you ask for holds the real value, and what your program logs is up to
  it. Anyone with a webhook URL can send signals to the strategy.
- **The SDK never retries a call.** It sends each call once; the `retryable` and `outcome_unknown` flags of an error are advice for you to act
  on, spelled as the language does (see [Retries and idempotency](#retries-and-idempotency)).

## Versioning

The SDK follows [semantic versioning](https://semver.org): a patch release never changes the API. While it is in preview (`0.x`) a
minor version may change the API, so pin the minor version you use; every release is listed in the releases of the repository.

The API it talks to is versioned in the path (`/v1`), and a new version of this SDK never changes what `/v1` does. `/v1` changes only
in ways that keep working code working: a new member in an answer and a new value of an enumeration are not breaking changes, so the SDK
reads them instead of failing.

An enumeration is a string type with constants for the values this version knows (`traderspost.OrderSideBuy`): a value a later version adds is kept as it is, so it reads and writes back unchanged, and `IsValid()` says whether it is one of the known ones. A member of an object that this version does not know is left out when the answer is read.

The package exposes the client and the models its signatures name: the request builders and plumbing of the generator are not part of it.

`traderspost.Version` is the version of the SDK.

## Documentation

- [API reference and guides](https://docs.traderspost.io)
- [The `tp` command line](https://github.com/TradersPost/traderspost-cli), for the same API from a terminal

## Licence

Licensed under the [Apache License 2.0](LICENSE).

## About this repository

Most of it is generated by a pinned OpenAPI Generator from the API description and is rewritten on every sync: do not edit
generated files by hand, because a sync replaces them. It is kept in step with the API by pull requests from the TradersPost
team. Report a problem with this SDK by [opening an issue](../../issues); for the API or your account, contact TradersPost support. Security problems: see [SECURITY.md](SECURITY.md).
