// Package traderspost is the Go client for the TradersPost API (https://docs.traderspost.io).
//
// Make a client with NewClient (it reads the token from TRADERSPOST_TOKEN, or take WithToken), then call the operations of its
// groups: every group is a field of the Client (Account, Strategies, Orders, ...) and an interface, so a test can replace it.
//
//	client, err := traderspost.NewClient()
//	if err != nil {
//		return err
//	}
//	strategies, err := client.Strategies.List(ctx, &traderspost.ListStrategiesParams{Owned: traderspost.Ptr(true)})
//
// A call answers the model of the API or an *Error (use errors.As, errors.Is with ErrNotFound and the other kinds, or IsNotFound and
// its siblings). An operation that can be previewed has a second method that answers what it would do (Enable, PreviewEnable). The
// client retries what is safe to retry and sends an Idempotency-Key with every write.
//
// The models, the enumerations and the types of this package that the groups of the client do not name (the Api...Request builders,
// APIClient, Configuration, GenericOpenAPIError, the ...Outcome, ...Written and ...Previewed unions) are generated plumbing that the
// package needs in one place; do not build on them.
package traderspost
