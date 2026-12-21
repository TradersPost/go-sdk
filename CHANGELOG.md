# Changelog

What changed in this SDK, newest first.

## Unreleased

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

