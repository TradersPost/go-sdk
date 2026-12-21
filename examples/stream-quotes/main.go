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
