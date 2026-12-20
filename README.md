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

The client talks to `https://api.traderspost.io` unless `TRADERSPOST_BASE_URL` is set (a development or staging server) or you pass
`WithBaseURL`: set both variables together when you run the example against another server, so a token made there is never sent to
production by accident.

## Configuration

`traderspost.NewClient(options...)` takes functional options and answers `(*Client, error)`. It fails at construction when there
is no token, so a missing token is never sent as an empty bearer.

| Option | Default | |
|---|---|---|
| `WithToken(token)` | `$TRADERSPOST_TOKEN` | The personal API token or OAuth access token. `NewClient` answers `traderspost.ErrMissingToken` when neither is set, and when you pass an empty token on purpose. |
| `WithBaseURL(url)` | `$TRADERSPOST_BASE_URL`, else `https://api.traderspost.io` | Another server (a mock, a proxy, staging). |
| `WithTimeout(d)` | 30 seconds | How long one attempt may take, from sending the request to reading the whole answer. `0` leaves the context of the call as the only limit. |
| `WithMaxRetries(n)` | 2 | How many times a call is retried after the first attempt. `0` turns retries off. |
| `WithHTTPClient(c)` | a new `http.Client` | Your `*http.Client` (transport, proxy, cookie jar, redirect policy). It is copied, not changed; the retries and the timeout wrap its transport. |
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
order, err := client.Orders.Create(ctx, accountID, traderspost.CreateOrderInput{Symbol: "AAPL", Side: traderspost.OrderSideBuy, OrderType: traderspost.OrderTypeValueMarket, Quantity: traderspost.Ptr("10")}, nil)
```

Decimal amounts (quantities, prices) are **strings**, so nothing is rounded on the way: `Quantity: traderspost.Ptr("10")`.

### Optional fields and `null`

Models are plain structs. An optional field is a pointer (`Quantity *string`): `nil` leaves it out of a request and is what you read when the
API left it out or answered `null`, a required field is a value, and a field that is required but may be `null` (`Pagination.NextCursor`) is a pointer
that is `nil` for `null`. To send an explicit `null` for an optional nullable field of a request (to clear a value), call the field's setter on the body:
`input.SetStrategyIdNull()`; a value in the field wins over it. The package has no dependencies besides the standard library.

### Pagination

`List` answers one page. Every list also has `ListAll`, an iterator (`iter.Seq2`) over every item of every page, which follows
`next_cursor` for you and fetches the next page only when the loop needs it. The loop ends at the first error, which it yields;
`Limit` sets the size of a page, and a `Cursor` starts the walk after that page.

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

The complete program is `examples/stream/main.go`. What the client does for you:

- Every connection opens a **new session** (a ticket works once), offers the subprotocol `traderspost.v1` with `Authorization: Bearer <ticket>`,
  waits for `hello`, and sends every subscription again (`Stream.Subscribe` adds one to a live stream).
- It pings every 20 s, treats 60 s of silence as a dead connection, and renews the session with `reauthorize` three minutes before it ends,
  without dropping the socket.
- A dropped connection is reconnected with a back-off (`min(30 s, 1 s * 2^n)` plus up to a second of jitter), after the `reconnect_after_ms` of a
  `goodbye` (with jitter up to 1.5 times it), or the `Retry-After` of a refused handshake. The wait ends at once when the context ends or `Close` is called.
- Close codes: `4400` (`ErrStreamProtocol`), `4403` (`ErrStreamAccessRemoved`) and `4410` (`ErrStreamIdle`) end the stream with that error and are not
  retried; `4409` (another connection replaced this one, `ErrStreamReplaced`) ends it too unless you pass `traderspost.StreamReconnectWhenReplaced()`.
  A session call that fails with a 401, 403, 404 or 422 ends it with that `*Error`.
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
`WithStreamGatewayURL` (or `TRADERSPOST_GATEWAY_URL`) points the stream at another gateway, and `WithStreamHTTPClient` gives it a private certificate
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
| `ErrPermission` | 403, and 402 for a plan without the API | `IsPermission(err)` |
| `ErrNotFound` | 404 | `IsNotFound(err)` |
| `ErrConflict` | 409 | `IsConflict(err)` |
| `ErrValidation` | 422 | `IsValidation(err)` |
| `ErrRateLimit` | 429 | `IsRateLimit(err)` |
| `ErrServer` | 5xx | `IsServer(err)` |
| `ErrConnection` | no answer: network, timeout, cancelled context | `IsConnection(err)` |
| `ErrRequest` | any other 4xx | |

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
- `Header`: the headers of the answer.

`apiErr.Retryable()` and `traderspost.IsRetryable(err)` say whether trying again later makes sense (429, 502, 503, 504, no answer; the client has already applied the rules above).
An error without an answer keeps its cause: `errors.Is(err, context.DeadlineExceeded)` works. The message never holds a header or a body.

## Retries and idempotency

Every write (POST, PUT, PATCH, DELETE) gets an `Idempotency-Key`: a random UUID per call, which you can replace with
`&traderspost.EnableStrategyParams{IdempotencyKey: traderspost.Ptr("my-key")}`. The same key is sent on every retry of the call, so
the API answers the first result and does nothing twice: a retried order is never a second order.

The client retries, up to `WithMaxRetries` times (2), with an exponential backoff with jitter that waits at least as long as the
`Retry-After` of the answer (at most 30 seconds). A missed write is better than a duplicated order, so the rule differs:

- A **read** is retried after a `429`, `502`, `503` or `504` and after any failure to get an answer.
- A **write** is retried only after a `429`; after a `503` that has a `Retry-After`, whose body is not `outcome_unknown: true` and whose
  headers do not say `Idempotency-Key-Kept: true`; and after a failure that happened before the request was sent (connection refused, DNS,
  TLS handshake). It is never retried after a bare `502`, a `503` without `Retry-After`, a `504`, or a timeout or reset while waiting for the answer.
- A write the API never repeats (creating, modifying and cancelling an order, closing positions: any failure keeps its key, and the
  same key is then refused) is retried only after a `429` (the API's own rate limit: nothing reached the broker, the same key is sent again after the `Retry-After`) or a failure that happened before the request was sent. It is never retried after a `502`, `503`, `504`, a timeout, a lost connection after sending, or `outcome_unknown`.
- No `4xx` other than `429` is ever retried. When the retries are used up, the last answer is the error. A cancelled context stops the waiting at once.

## Testing your code

Every group is an interface and a field of `Client`, so a test replaces the groups the code under test uses, or the code takes a small
interface of its own that `client.Account` satisfies, or the test replaces the HTTP transport (`WithHTTPClient` with your
`http.RoundTripper`; use `WithMaxRetries(0)` so a scripted failure is not retried).

```go
// What the code needs of the client: a test passes a fake of it, the program passes client.Account.
type AccountReader interface {
	Get(ctx context.Context) (*traderspost.AccountDetails, error)
}

func accountName(ctx context.Context, accounts AccountReader) (string, error) {
	account, err := accounts.Get(ctx)
	if err != nil {
		return "", err
	}
	return account.Name, nil
}

type fakeAccounts struct{}

func (fakeAccounts) Get(context.Context) (*traderspost.AccountDetails, error) {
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
- Every write carries an `Idempotency-Key`, and a retry carries the same one.
- Decimal amounts (quantities, prices) are **strings**, so nothing is rounded on the way.
- Errors are `application/problem+json` (RFC 9457) with a stable `code`.

## Versioning

The SDK follows [semantic versioning](https://semver.org). The API is at version 1 (`/v1`): new members of answers and new values
of enumerations are not breaking changes, so the client reads them. An enumeration is a string type with constants for the values
this version knows (`traderspost.OrderSideBuy`): a value a later version adds is kept as it is, so it reads and writes back
unchanged, and `IsValid()` says whether it is one of the known ones; an unknown member of an object is kept in `AdditionalProperties`.
`traderspost.Version` is the version of the SDK. While the SDK is in preview (`0.x`) a minor version may change its surface.

The package holds, besides the client, the generated machinery it is built on (the `Api...Request` builders, `APIClient`,
`Configuration`, `GenericOpenAPIError`, the `...Outcome`, `...Written` and `...Previewed` unions): Go cannot hide it in
the package, but it is not part of the SDK's surface and may change in any release. Use the groups of the client.

## Documentation

- [API reference and guides](https://docs.traderspost.io)
- [The `tp` command line](https://github.com/TradersPost/traderspost-cli), for the same API from a terminal

## Licence

Licensed under the [Apache License 2.0](LICENSE).

## About this repository

Most of it is generated by a pinned OpenAPI Generator from the API description and is rewritten on every sync: do not edit
generated files by hand, because a sync replaces them. It is kept in step with the API by pull requests from the TradersPost
team. Report a problem with this SDK by [opening an issue](../../issues); for the API or your account, contact TradersPost support. Security problems: see [SECURITY.md](SECURITY.md).
