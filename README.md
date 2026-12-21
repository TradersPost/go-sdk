# TradersPost Go SDK

The Go client for the [TradersPost API](https://docs.traderspost.io), generated from the API's OpenAPI description. Use it to
read and change your account, strategies, subscriptions, orders and positions from Go code.

| | |
|---|---|
| Package | module `github.com/TradersPost/traderspost-go` (import it as `traderspost`) |
| Requires | Go 1.26 or newer |
| API | `https://api.traderspost.io`, version 1 (`/v1`) |
| Status | **Preview.** Not published to the Go module proxy yet. |

## Install

```bash
go get github.com/TradersPost/traderspost-go
```

## Authentication

Every call sends `Authorization: Bearer <token>`. A token is one of:

- a **personal API token**, made in your account settings, for your own account;
- an **OAuth access token**, which a trader's approval gives your app, for the accounts that approved it.

A token acts for one account and carries the scopes it was given. Live trading needs `write:trading:live`; the default scopes
cover reading, configuration and paper trading. Keep tokens out of source control: set `TRADERSPOST_TOKEN` in the environment of
your program and `NewClient` reads it.

## Quick start

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/TradersPost/traderspost-go"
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

The client talks to `https://api.traderspost.io` unless you pass `WithBaseURL`. It reads no environment variable for the address (only
`TRADERSPOST_TOKEN` for the token), so a stray variable can never send a real token to another server.

## Configuration

`traderspost.NewClient(options...)` takes functional options and answers `(*Client, error)`. It fails at construction when there
is no token, so a missing token is never sent as an empty bearer.

| Option | Default | |
|---|---|---|
| `WithToken(token)` | `$TRADERSPOST_TOKEN` | The personal API token or OAuth access token. `NewClient` answers `traderspost.ErrMissingToken` when neither is set, and when you pass an empty token on purpose. |
| `WithBaseURL(url)` | `https://api.traderspost.io` | Another server (a mock, a proxy, staging). |
| `WithTimeout(d)` | 30 seconds | How long one request may take, from sending the request to reading the whole answer. `0` leaves the context of the call as the only limit. |
| `WithHTTPClient(c)` | a new `http.Client` | Your `*http.Client` (transport, proxy, cookie jar, redirect policy). It is copied, not changed; the timeout and the Idempotency-Key wrap its transport. |
| `WithGatewayURL(url)` | the address the streaming session names | Another stream gateway for the streams of the client. |
| `WithCABundle(path)` | the system's authorities | Also trusts the CA of a PEM file, for the REST calls and the stream sockets. |
| `WithUserAgentSuffix(s)` | none | Your application's name, added to the User-Agent (`traderspost-go/0.1.0 my-bot/2.0`). |

The client is safe for concurrent use: make one and share it. There is nothing to close.

Every group of the API is a field of the client (`Account`, `Strategies`, `Orders`, `ConnectionAccounts`, ...) and has one method
per operation, named for what it does. A call takes a context, the identifiers of the path, the required query parameters, the body when the operation has one,
and last a pointer to the optional parameters, which may be `nil`; it answers a model of the package and an error. The body is always
the argument after the identifiers: a value when the operation needs one (`Create`), a pointer when it may be left out (`Update`,
`Streaming.Open`): `nil` sends `{}`. Fields of a body you leave unset are left out of the request, never sent as `null` or `false`. Set an optional
parameter with `traderspost.Ptr`.

```go
account, err := client.Account.Get(ctx)
strategies, err := client.Strategies.List(ctx, &traderspost.ListStrategiesParams{Owned: traderspost.Ptr(true)})
enabled, err := client.Strategies.Enable(ctx, id, nil)
order, err := client.Orders.Create(ctx, accountID, traderspost.CreateOrderInput{Symbol: "AAPL", Side: traderspost.OrderSideBuy, OrderType: traderspost.OrderTypeMarket, Quantity: traderspost.Ptr(traderspost.Decimal("10"))}, nil)
```

Decimal amounts an input sends (quantities, prices) are `traderspost.Decimal`, a string type: nothing is rounded on the way, and there is no constructor from a float (0.1 + 0.2 is not 0.3 in one). `ParseDecimal(text)` checks one early (digits, optional minus and fraction, no exponent) and writes a negative zero as zero; a `Decimal` that is not a plain decimal makes the call fail with `ErrInvalidArgument` before anything is sent. The answers keep their amounts as strings. Every parameter that takes a record id takes a `string`, and so does the `Id` of a model: pass it back as it is.

### Options of one call

Every method takes call options as its last arguments (`traderspost.CallOption`); a call without them is unchanged. Cancelling a call is the
context. There is no option for retries: the client never retries.

| Option | |
|---|---|
| `WithTimeout(d)` | The deadline of this call, headers and body, instead of the client's. |
| `WithIdempotencyKey(key)` | The key a write is sent with, instead of the random one. It wins over `IdempotencyKey` in the params, and a read ignores it. |
| `WithHeaders(h)` | Extra request headers (a trace id). `Authorization`, `Content-Type`, `Accept` and `Idempotency-Key` are never replaced. |
| `WithOnResponse(f)` | Called with the status, headers and request id (`ResponseInfo`) of the final answer, also an error answer. |

```go
traceID := "trace-1"
order, err := client.Orders.Create(ctx, accountID, traderspost.CreateOrderInput{Symbol: "AAPL", Side: traderspost.OrderSideBuy, OrderType: traderspost.OrderTypeMarket}, nil,
	traderspost.WithTimeout(5*time.Second),
	traderspost.WithHeaders(http.Header{"X-Trace-Id": {traceID}}),
	traderspost.WithOnResponse(func(info traderspost.ResponseInfo) { log.Println(info.StatusCode, info.RequestID) }),
)
```

`WithTimeout` is also an option of `NewClient` (the default of every call). A small interface of your own for a fake
(`Get(ctx context.Context, opts ...traderspost.CallOption) (...)`) takes the options too.

### Optional fields and `null`

Models are plain structs. An optional field is a pointer (`Quantity *Decimal` on an input, `*string` on an answer): `nil` leaves it out of a request and is what you read when the
API left it out or answered `null`, a required field is a value, and a field that is required but may be `null` (`Pagination.NextCursor`) is a pointer
that is `nil` for `null`. To send an explicit `null` for an optional nullable field of a request (to clear a value), call the field's setter on the body:
`input.SetStrategyIdNull()`; a value in the field wins over it. The package has no dependencies besides the standard library.

### Pagination

`List` answers one page. Every list also has `ListAll`, an iterator (`iter.Seq2`) over every item of every page, which follows
`next_cursor` for you and fetches the next page only when the loop needs it. The loop ends at the first error, which it yields;
`Limit` sets the size of a page, and a `Cursor` starts the walk after that page. It makes one request per page and never reads ahead, so
stopping the loop (`break`) stops the requests; there is no helper that collects everything into a slice.

```go
for strategy, err := range client.Strategies.ListAll(ctx, &traderspost.ListStrategiesParams{Limit: traderspost.Ptr(int32(100))}) {
	if err != nil {
		return err
	}
	fmt.Println(strategy.Name)
}
```

### What else an answer says

A call answers the model and an error, nothing else. To read the status and the headers of the answer (`Idempotent-Replayed`, the
request id, the rate limit), hand the call a context made by `CaptureResponse`:

```go
var info traderspost.ResponseInfo
order, err := client.Orders.Create(traderspost.CaptureResponse(ctx, &info), accountID, *input, nil)
fmt.Println(info.RequestID, info.Replayed, info.RateLimitRemaining)
```

`ResponseInfo` holds `StatusCode`, `Header`, `RequestID`, `Replayed` and `RateLimitLimit`, `RateLimitRemaining`, `RateLimitReset`
(`-1` when the answer has none). It is filled for failed calls too, and by the last page of a `ListAll`.

## Another environment (development and testing)

A client made with `NewClient` talks to production and needs no configuration. To reach another environment (a development stack, staging, a
mock) there are three explicit ways. The client never reads an address from the environment on its own, so a stray variable cannot send
your token to another server.

1. **Options.** `WithBaseURL` for the API and `WithGatewayURL` for the stream gateway (the default is the address the streaming session names).
2. **`NewClientFromEnv`.** An opt-in helper for the development, tests and CI of your own application: it reads `TRADERSPOST_TOKEN`,
   `TRADERSPOST_BASE_URL` and `TRADERSPOST_GATEWAY_URL` (and nothing else) when you call it. An option you pass still wins, and an empty variable
   is not set. An application of your customers uses `NewClient`.
3. **A private certificate authority.** `WithCABundle(path)` trusts the CA of a PEM file besides the system's, for the REST calls and for the
   sockets of the streams made from `client.Streaming`. (Go reads `SSL_CERT_FILE` on Linux only, so nothing relies on it. With your own
   `http.Client` in `WithHTTPClient`, trust the CA in its transport and give the same client to `WithStreamHTTPClient`.)

```go
// 1. Options
client, err := traderspost.NewClient(
	traderspost.WithBaseURL("https://api.dev.example:8443"),
	traderspost.WithGatewayURL("wss://stream.dev.example:8443"),
	traderspost.WithCABundle("/etc/dev-ca.pem"),
)

// 2. The environment, when you ask for it
client, err = traderspost.NewClientFromEnv(traderspost.WithCABundle("/etc/dev-ca.pem"))
```

## Streaming

`NewStream` keeps one WebSocket on one endpoint connected: quotes on `traderspost.MarketStream`, orders and positions on
`traderspost.TradingStream`. Run one stream for each endpoint you use; they are independent. It needs the `stream:market` or
`stream:trading` scope. Messages arrive through a range-over-func iterator, in order, across reconnects.

```go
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
```

**Market data from a TradersPost Paper account.** A TradersPost Paper account is an account like any other, and it streams quotes (not orders or positions). A token with `stream:market` whose only account is Paper gets a market-only session: `Accounts` lists the Paper account with `Channels` `["quotes"]`, and there is no trading endpoint. Subscribe to its quotes with no `Accounts` (every account, the default) or by naming its id in `Accounts`; each quote is tagged with the Paper account's id. TradersPost's own feeds (`HelloMessage.Sources`: `massive`, `traderspost`) stay available by name, and naming only `Sources` leaves the accounts empty:

```go
subscription := traderspost.QuoteSubscription("AAPL")
subscription.Sources = []string{"massive"}
stream := traderspost.NewStream(client.Streaming, traderspost.MarketStream, traderspost.WithStreamSubscription(subscription))
```

A quote from a source has `m.Source.Source` set and no account. Orders and positions need a broker account that streams them (a broker's own paper account works); naming the Paper account for them is refused by the gateway as `insufficient_scope`. A `traderspost.TradingStream` on a session without a trading endpoint (the token lacks `stream:trading`, or none of its accounts carries orders and positions) ends at once with `ErrStreamEndpointUnavailable` (`StreamReasonNoScope`), without connecting. For a Paper account's orders and positions, poll `client.Orders.List` and `client.Positions.List`.

The complete program is `examples/stream/main.go`. What the client does for you:

- Every connection opens a **new session** (a ticket works once), offers the subprotocol `traderspost.v1` with `Authorization: Bearer <ticket>`,
  waits for `hello`, and sends every subscription again (`Stream.Subscribe` adds one to a live stream).
- It pings every 20 s, treats 60 s of silence as a dead connection, and renews the session with `reauthorize` three minutes before it ends,
  without dropping the socket.
- Every reconnect waits, even after a clean close right after connecting: a back-off of `min(30 s, 1 s * 2^n)` plus up to a second of jitter,
  which grows with every failure and starts again at 1 s only after a connection stayed up for 30 s (a connect or a first message does not reset it).
  A `goodbye` with `reconnect_after_ms` (with jitter up to 1.5 times it) and a `Retry-After` of the session call or of a refused handshake (seconds or a
  date, honored in full) can lengthen the wait, never shorten it below the back-off. The wait ends at once when the context ends or `Close` is called.
- The market and the trading stream of one client share a session request: the session holds a ticket for each endpoint, and the second stream
  takes the ticket the first left, if it connects within 10 s, the ticket has more than 10 s left, and the session says when it ends (a session
  without an expiry is never shared). A ticket is used once, a reconnect opens a session of its own, and a failed request is not kept. (This
  needs `NewStream(client.Streaming, ...)`; your own `StreamSessions` makes one request per connection.)
- Each connection makes one session request (or shares one), and the renewal makes one more per session, not sooner than half of what is left of it (and 10 s),
  and it is not repeated when it fails: the socket ends with its session and the reconnect (with its back-off) opens the next.
- Close codes: `4400` (`ErrStreamProtocol`), `4403` (`ErrStreamAccessRemoved`) and `4410` (`ErrStreamIdle`) end the stream with that error and are not
  retried; `4409` (another connection replaced this one, `ErrStreamReplaced`) ends it too unless you pass `traderspost.StreamReconnectWhenReplaced()`.
  A session call or a handshake that fails with any `4xx` but a 429 (or 408 for a handshake) ends the stream with that error, except that a handshake refused with a `401` is tried once more with a fresh session (a second `401` in a row ends it; a connection that reached `hello` resets the count); only a 429, a 5xx and a lost connection are waited out and tried again.
- Messages are typed (`*QuoteMessage`, `*OrderMessage`, `*PositionMessage`, `*SnapshotMessage`, `*AccountStatusMessage`, ...), decimals stay strings,
  and every message keeps its JSON in `Raw()`. A type or field this version does not know never ends a stream: it arrives as `*UnknownMessage`.
  Enumerations keep a value they do not know.
- **Backpressure.** At most 1024 messages wait for the consumer (`WithStreamQueueSize`). When the queue is full, the oldest waiting quote is dropped
  for the new message (quotes are conflated: the latest replaces the last); orders, positions and snapshots are never dropped, the socket waits for the
  consumer instead.
- `Close` is idempotent and releases the socket and every goroutine. A token or ticket is never part of an error message.
- For tests, `WithStreamDialer`, `WithStreamClock`, `WithStreamTimings` and `WithStreamJitter` replace the socket, the time and the timings, and
  `StreamSessions` is the one-method interface `client.Streaming` satisfies.

After a gap in orders or positions, the next `*SnapshotMessage` replaces what you hold. The wire protocol is in the Streaming guide.

An `*OrderMessage` carries what happened in `Event` (`traderspost.OrderEventFilled`, ...), the whole order in `Data` (a `traderspost.Order`) and, for a fill, the fill in `Fill` (`*traderspost.StreamFill`: `Quantity`, `Price`, `ExecutionID`). A `*PositionMessage` carries a `traderspost.PositionChange` in `Data` (`Symbol`, `Side`, `Quantity`, `Closed`, and `AverageEntryPrice`, a `*string` that is nil when the broker does not report it); a `*SnapshotMessage` holds full `traderspost.Position` values in `Positions` and orders in `Orders`. The account of an order, position or snapshot is on the message itself (`m.ConnectionAccountID`, `m.Mode`, `m.BrokerSlug`); a quote has it in `m.Source`.

The stream also reports its own state in the same iterator: `*ConnectingMessage`, `*ConnectedMessage` (`Reconnected` is true after the first
connection), `*ReconnectingMessage` (`Attempt`, `Wait`, `Reason`, `Code`) and a last `*EndedMessage` (`Reason`, `Err`). `Reason` is a typed
`traderspost.StreamReason`, never the text of the WebSocket library. `stream.Unsubscribe(id)` withdraws what `stream.Subscribe(...)` returned.
`WithStreamGatewayURL` points the stream at another gateway, and `WithStreamHTTPClient` gives it a private certificate
authority. An ended stream is not started again: make a new one with `NewStream`. The documentation has the details.

## Dry runs

Fifty operations can be previewed. Each has two methods: `Enable` does it and answers what it came to, and `PreviewEnable` sends
the same request with `dry_run=true`, changes nothing and answers what the call would do.

```go
preview, err := client.Strategies.PreviewEnable(ctx, id, nil)
for _, strategy := range preview.WouldChange {
	fmt.Println("would enable", strategy.Name)
}
enabled, err := client.Strategies.Enable(ctx, id, nil)
```

## Errors

A failed call answers a `*traderspost.Error`. Get it with `errors.As`, or test its kind with `errors.Is` and the sentinels, or
the helpers that do the same:

| Kind | Status | Helper |
|---|---|---|
| `ErrAuthentication` | 401 | `IsAuthentication(err)` |
| `ErrBadRequest` | 400 | `IsBadRequest(err)` |
| `ErrPaymentRequired` | 402, a plan without the API | `IsPaymentRequired(err)` |
| `ErrPermission` | 403 (`RequiredScopes()` says which scopes) | `IsPermission(err)` |
| `ErrNotFound` | 404 | `IsNotFound(err)` |
| `ErrConflict` | 409 | `IsConflict(err)` |
| `ErrValidation` | 422 | `IsValidation(err)` |
| `ErrRateLimit` | 429 | `IsRateLimit(err)` |
| `ErrServer` | 5xx | `IsServer(err)` |
| `ErrConnection` | no answer: refused, reset, DNS, TLS, cancelled context | `IsConnection(err)` |
| `ErrTimeout` | the deadline passed, before the headers or while the body was read | `IsTimeout(err)` |
| `ErrRequest` | any other status (405, 410, 413, ...), never lost | |
| `ErrConfiguration`, `ErrInvalidArgument` | not an answer of the API: a client that cannot be made, a call refused before it was sent | |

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

The members of the error:

- `StatusCode`: the HTTP status (`0` when there was no answer);
- `Code`: the stable name of the problem (`not_found`, `validation_failed`, `rate_limited`, ...): branch on it, not on the message;
- `Message`: the detail of the problem, else its title;
- `Problem`: the `application/problem+json` body (`*traderspost.Problem`); `FieldErrors()` lists the fields of a 422 (`Field`, `Message`);
- `RequestID`: quote it to TradersPost support (`X-Request-Id`, else the problem's);
- `RetryAfter`: how long the API asked to wait (`0` when it did not ask);
- `Header`: all the headers of the answer;
- `Body`: the raw body of the answer;
- `IdempotencyKey`: the key a write was sent with (empty for a read).

An error without an answer keeps its cause: `errors.Is(err, context.DeadlineExceeded)` works. The message never holds a header or a body.

## The SDK never retries a call

The client sends each call once. A failure is returned as an `*traderspost.Error` and **you** decide what to do: wait, repeat, read the
state, give up. Nothing is repeated behind your back, so a slow answer never turns into two orders. The timeout (`WithTimeout`, 30 seconds
by default) covers the answer and its body together.

Every write (POST, PUT, PATCH, DELETE) is sent with an `Idempotency-Key`: a random UUID per call, which you can replace with
`&traderspost.EnableStrategyParams{IdempotencyKey: traderspost.Ptr("my-key")}`. A call that fails carries the key it was sent with in
`Error.IdempotencyKey`. Repeating the call with **the same key** makes the API answer the first result and do nothing twice. Repeating it
*without* the key is a new call with a new key, which is not protected against a duplicate.

What the error gives you to decide: `StatusCode`, all the `Header`s, the parsed `Problem`, the raw `Body`, `RequestID`, `RetryAfter`
(from `Retry-After`, seconds or an HTTP date, `0` when absent) and `IdempotencyKey`. A call without an answer (a timeout, a reset, a
refused connection) has no status, and `errors.Is` and `Unwrap` reach its cause.

`apiErr.Retryable()` and `traderspost.IsRetryable(err)` are **advice only**: true where sending the same call again is safe. For a read
that is after a `429`, `502`, `503`, `504` or no answer (a timeout included). For a write it is after a `429`, a `503` with `Retry-After`
(not `outcome_unknown`, key not kept) and a connection that failed before the request was sent. For an order or position write (create,
modify, cancel, close) it is after a `429` or a failure before the request was sent, never after a `503`. It is false for a write after a
bare `502`, `503` or `504`, a timeout, a reset or a body that broke off: that write may have been applied, so read the state, or repeat it
with the same key. It is false for every other `4xx`. An error you build with `traderspost.NewError` is retryable for a `429` only.

`OutcomeUnknown()` (and `traderspost.IsOutcomeUnknown(err)`) is true only for a write (POST, PUT, PATCH, DELETE) that may have been applied and
whose answer the client does not have or whose status does not say: a timeout or a lost connection after the request was sent, a body that
broke off, a bare `502`, `503` or `504` (a `503` without `Retry-After`, or with `outcome_unknown` or `Idempotency-Key-Kept: true`), a `408`.
For an order or position write (create, modify, cancel, close) it is true after any `5xx` (`500`, `502`, `503` with or without `Retry-After`, `504`) and after a `408`, whatever `Retry-After` or the body say. It is never true for a read, for a `429`, for a `4xx` other than `408`, or for a failure before the request was sent, and never together with `Retryable()`.
When `OutcomeUnknown` is true the call may have been applied: read the state, or repeat it with the same idempotency key; never repeat it with a new key.

```go
order, err := client.Orders.Create(ctx, accountID, *input, nil)
var apiErr *traderspost.Error
if errors.As(err, &apiErr) && apiErr.Retryable() {
	// Retryable is true for a 429 (and for the other cases where repeating is safe). RetryAfter is 0 when the API did not say.
	time.Sleep(apiErr.RetryAfter)
	// The same key: if the first call was applied after all, this answers its result, and it is never a second order.
	params := &traderspost.CreateConnectionAccountOrderParams{IdempotencyKey: &apiErr.IdempotencyKey}
	order, err = client.Orders.Create(ctx, accountID, *input, params)
}
```

## Testing your code

Every group is an interface and a field of `Client`, so a test replaces the groups the code under test uses, or the code takes a small
interface of its own that `client.Account` satisfies, or the test replaces the HTTP transport (`WithHTTPClient` with your
`http.RoundTripper`).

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
and overrides the methods the test calls.

## Safe trading

- Preview a write before you send it (`PreviewCreate` next to `Create`).
- Every write carries an `Idempotency-Key`, which the error names, so you can repeat a write with the same key. The client never retries by itself.
- Decimal amounts an input sends (quantities, prices) are `traderspost.Decimal`, a string type that is never a float, so nothing is rounded on the way. The answers keep their amounts as strings.
- Errors are `application/problem+json` (RFC 9457) with a stable `code`.

## Versioning

The SDK follows [semantic versioning](https://semver.org). The API is at version 1 (`/v1`): new members of answers and new values
of enumerations are not breaking changes, so the client reads them. An enumeration is a string type with constants for the values
this version knows (`traderspost.OrderSideBuy`): a value a later version adds is kept as it is, so it reads and writes back
unchanged, and `IsValid()` says whether it is one of the known ones; an unknown member of an object is kept in `AdditionalProperties`.
`traderspost.Version` is the version of the SDK. While the SDK is in preview (`0.x`) a minor version may change its surface.

The package exposes the client and the models its signatures name: the request builders and plumbing of the generator are not part of it.

## Documentation

- [API reference and guides](https://docs.traderspost.io)
- [The `tp` command line](https://github.com/TradersPost/traderspost-cli), for the same API from a terminal

## Licence

Licensed under the [Apache License 2.0](LICENSE).

## About this repository

Most of it is generated by a pinned OpenAPI Generator from the API description and is rewritten on every sync: do not edit
generated files by hand, because a sync replaces them. It is kept in step with the API by pull requests from the TradersPost
team. Report a problem with this SDK by [opening an issue](../../issues); for the API or your account, contact TradersPost support. Security problems: see [SECURITY.md](SECURITY.md).
