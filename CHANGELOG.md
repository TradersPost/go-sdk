# Changelog

What changed in this SDK, newest first.

## Unreleased

### 2026-12-22 (API description 0cbb87a8ad0e)

**Breaking changes**

- Go: a stream whose only subscription is refused ends with an error: When the gateway refuses a subscribe and no other subscription is accepted or waiting, `Messages` yields the error message and then ends with a `*StreamSubscriptionRefusedError`. Beside a live subscription the refusal stays a message.

**New**

- Go: the OAuth helpers take a CA bundle: `OAuthConfig.CABundle` is the path of a PEM file of certificate authorities to trust besides the system's, as `WithCABundle` of the client.
- Go: a token provider for access tokens that change while the client lives: `WithTokenProvider` takes the place of `WithToken`: the client asks your function before every request and every streaming session. A provider that fails or returns nothing fails the call with `ErrConfiguration` before anything is sent. A stream that never connected ends with the error; a connected one asks again.
- Sign in with OAuth: the helpers for every step: Every SDK now has the OAuth authorization code flow with PKCE that the API supports: build the authorization request, read the redirect (state and issuer checked), trade the code for tokens, renew them, read the server's settings and register an app. Public apps and apps with a secret both work, scopes are typed, a refusal is an `OAuthError` with its code, status and wait, and every address must be `https`. The helpers need no token or client, and the SDK does not store or renew tokens for you.
- Positions have a current price; option positions and orders name their contract: A position now has `current_price`, null when the broker gives none. An option position has `underlying_symbol`, `strike_price`, `option_type` and `expiration_date`, and an option order and its legs add `underlying_symbol` and `strike_price`. All are null for anything that is not an option, and streamed orders and positions carry them too.

**Fixed**

- Go: a token is expired from the instant it expires: `TokenSet.Expired` now counts the instant of expiry as expired, so a token that the server says has no time left is reported expired on Windows too.
- Go: printing a group of the client no longer shows the token: `fmt.Printf("%+v", client.Orders)` showed the token the client was made with; the groups of the client no longer hold it.
- Go: a write the API calls unknown is an unknown outcome on any status: `OutcomeUnknown()` is true when the answer to a write says `outcome_unknown: true`, also on a 4xx such as 422 `order_modify_failed`, and `Retryable()` is then false. A preview (dry run) is never of unknown outcome.
- A reused subscription ID can be unsubscribed again: After Unsubscribe, a new subscription with the same ID can be withdrawn on the same connection too.
- Go: a write is never sent twice by the HTTP library: Go's HTTP library sends a request with an Idempotency-Key again when a reused connection closes before the answer, so one call could send an order or a cancel twice. One call is now one request. A TLS failure after the request was sent is also reported as an unknown outcome, no longer as safe to retry.
- A 409 idempotency_in_progress on a write is an unknown outcome: That answer does not say whether the first call was applied, so the error now reports outcome unknown and carries the key. Do not place the order again under a new key: with Retry-After, wait and repeat with the same key, otherwise read the state first.
- A null member of an order is left out of the request: A member set to null (`stopPrice: null`, `stop_price=None`, `SetStopPriceNull()`) was sent as null, so repeating an order with its idempotency key could be refused as a different request. Null members of order and position requests are no longer sent.
- A huge or negative Retry-After is read safely: A `Retry-After` is read as at most ten years, so a hostile number can no longer overflow a duration or fail the call, and a negative value is no advice at all. The error still carries the wait for you to read.
- A stream waits at most an hour because a server asked: A stream that is refused with a `Retry-After` waits the time the server asked for, but never more than one hour, so a wrong or hostile value cannot park the stream for years. The other SDKs already did this.
- The token provider examples never send a spent refresh token again: They forget the refresh token before they send it and keep the new tokens in memory before they store them, so a failed refresh or store never revokes the sign-in.
- An unreadable answer to a write leaves its outcome unknown: A success answer to a write that cannot be read (an HTML page, cut off JSON) now says the outcome is unknown and keeps the idempotency key: read the state, or repeat the call with that key.

### 2026-12-21 (API description e01f41e68979)

**Breaking changes**

- A path on the gateway URL is kept in front of the stream path: A gateway at `https://proxy.example/tp` is reached at `/tp/stream/market`, as the path of the base URL already was for REST calls; it was refused before.
- The Go module is github.com/TradersPost/traderspost-go-sdk: The Go SDK now lives in `github.com/TradersPost/traderspost-go-sdk` (it was `github.com/TradersPost/traderspost-go`), and that is its module path. Run `go get github.com/TradersPost/traderspost-go-sdk` and change the import paths in your code; the package name `traderspost` and the API are unchanged.
- Protected headers and keys on reads or previews are refused: `WithHeaders` naming Authorization, Content-Type, Accept or Idempotency-Key, and an idempotency key on a read or a preview, fail with `ErrInvalidArgument` and send nothing. A preview no longer carries a random key.
- A per-call User-Agent header is refused: `WithHeaders` naming User-Agent now fails with `ErrInvalidArgument` and sends nothing; add your application to it with `WithUserAgentSuffix` on the client.

**New**

- The Go examples are the five every SDK has: The dry-run, another-environment, stream-orders and stream-quotes programs join the quick start; `go vet` and `go build` compile all five and the README shows them. `examples/stream` is now `examples/stream-quotes`.
- Install the SDK from its package registry: The README and the documentation now install the SDK from its registry (`pip install traderspost`, `npm install @traderspost/sdk`, `composer require traderspost/sdk`, `gem install traderspost`, `cargo add traderspost`, a Maven dependency on `io.traderspost:traderspost-sdk`, `dotnet add package TradersPost`, and `go get` for Go), instead of from a checkout of the repository.

**Fixed**

- The Go SDK keeps more connections open for concurrent calls: Without an HTTP client of your own, the SDK now keeps up to 100 idle connections per host instead of the standard library's 2, so concurrent calls reuse connections instead of opening a new one each time. A client you pass in is used as it is.
- Stream messages are read in one pass: A quote, an order or a position is parsed once instead of twice, and a snapshot decodes its items together; about a third less time per message and a fifth less for a large snapshot.
- The description says a preview takes no Idempotency-Key: The description of the `dry_run` parameter and of the `Idempotency-Key` header now say that a preview changes nothing and reserves no key, so there is no key to send with it. The behaviour of the API and the SDK methods is unchanged.

### 2026-12-21 (API description 9b82f676c0e3)

**New**

- The hello and subscribed messages list their sources: HelloMessage carries the market data sources the socket offers and SubscribedMessage the ones a subscription named, so a program can see which feeds it has.
- TradersPost Paper accounts stream quotes: A TradersPost Paper account now streams quotes like any other account: it is listed in the session's accounts with the quotes channel, and its quotes arrive tagged with its id. With the market scope a session opens even when no account carries orders or positions, with only the market endpoint. Orders and positions still need a broker account that streams.

**Fixed**

- A missing trading endpoint is explained: Asking for orders or positions when the session has no trading endpoint now says why: the token lacks the trading scope or no account carries orders and positions. It used to blame only the scope.
- The READMEs match the code: The README of each SDK is corrected where it described something the code no longer does: supported versions, error classes, streaming helpers and links to the documentation.

